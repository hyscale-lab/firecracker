// SPDX-License-Identifier: GPL-2.0
/*
 * Nexus channel endpoint: a character device per channel device of
 * Firecracker. mmap() gives the three regions, poll() and read() the wakeups
 * from the peer, and an ioctl rings the peer's doorbell. The driver moves no
 * data and does not look at the rings; nexus_channel.h has the interface.
 */
#include <linux/atomic.h>
#include <linux/fs.h>
#include <linux/interrupt.h>
#include <linux/io.h>
#include <linux/miscdevice.h>
#include <linux/mm.h>
#include <linux/huge_mm.h>
#include <linux/module.h>
#include <linux/pci.h>
#include <linux/poll.h>
#include <linux/sched/mm.h>
#include <linux/uaccess.h>
#include <linux/wait.h>

#include "nexus_channel.h"

static bool huge_pages;
module_param(huge_pages, bool, 0444);
MODULE_PARM_DESC(huge_pages, "Use aligned PMD mappings for shared regions");

struct nexus_dev {
	struct miscdevice misc;
	char name[sizeof("nexus-") + NEXUS_ID_LEN];
	void __iomem *regs;
	phys_addr_t ctrl, shared;	/* guest physical start of BAR 2 and 4 */
	struct nexus_sizes sizes;
	wait_queue_head_t wait;
	atomic64_t wakeups;		/* interrupts since the last read() */
};

static struct nexus_dev *nexus_of(struct file *file)
{
	/* misc_open() left the miscdevice in private_data. */
	return container_of(file->private_data, struct nexus_dev, misc);
}

static irqreturn_t nexus_irq(int irq, void *data)
{
	struct nexus_dev *vd = data;

	atomic64_inc(&vd->wakeups);
	wake_up_interruptible(&vd->wait);
	return IRQ_HANDLED;
}

/* As an eventfd: 8 bytes, the count since the last read, which it clears. */
static ssize_t nexus_read(struct file *file, char __user *buf, size_t len,
			   loff_t *pos)
{
	struct nexus_dev *vd = nexus_of(file);
	u64 count;

	if (len < sizeof(count))
		return -EINVAL;
	while (!(count = atomic64_xchg(&vd->wakeups, 0))) {
		if (file->f_flags & O_NONBLOCK)
			return -EAGAIN;
		if (wait_event_interruptible(vd->wait,
					     atomic64_read(&vd->wakeups)))
			return -ERESTARTSYS;
	}
	return put_user(count, (u64 __user *)buf) ? -EFAULT : sizeof(count);
}

static __poll_t nexus_poll(struct file *file, poll_table *wait)
{
	struct nexus_dev *vd = nexus_of(file);

	poll_wait(file, &vd->wait, wait);
	return atomic64_read(&vd->wakeups) ? EPOLLIN | EPOLLRDNORM : 0;
}

static long nexus_ioctl(struct file *file, unsigned int cmd, unsigned long arg)
{
	struct nexus_dev *vd = nexus_of(file);

	switch (cmd) {
	case NEXUS_IOC_DOORBELL:
		/* KVM turns this write into the peer's wakeup event. */
		iowrite32(1, vd->regs + NEXUS_REG_DOORBELL);
		return 0;
	case NEXUS_IOC_SIZES:
		return copy_to_user((void __user *)arg, &vd->sizes,
				    sizeof(vd->sizes)) ? -EFAULT : 0;
	}
	return -ENOTTY;
}

static unsigned long nexus_shared_pfn(struct vm_area_struct *vma,
				      unsigned long address)
{
	struct nexus_dev *vd = vma->vm_private_data;
	unsigned long base = (unsigned long)NEXUS_MAP_SHARED <<
			     (NEXUS_MAP_SHIFT - PAGE_SHIFT);

	/* vm_pgoff advances when mprotect/munmap splits the original VMA. */
	return PHYS_PFN(vd->shared) + (vma->vm_pgoff - base) +
	       ((address - vma->vm_start) >> PAGE_SHIFT);
}

static vm_fault_t nexus_shared_fault(struct vm_fault *vmf)
{
	return vmf_insert_pfn(vmf->vma, vmf->address,
			      nexus_shared_pfn(vmf->vma, vmf->address));
}

#ifdef CONFIG_ARCH_SUPPORTS_PMD_PFNMAP
static vm_fault_t nexus_shared_huge_fault(struct vm_fault *vmf,
					unsigned int order)
{
	struct vm_area_struct *vma = vmf->vma;
	unsigned long address = vmf->address & PMD_MASK;
	unsigned long pfn;

	/* Never map bytes outside this VMA, including after a partial unmap. */
	if (!huge_pages || order != PMD_ORDER || address < vma->vm_start ||
	    PMD_SIZE > vma->vm_end - address)
		return VM_FAULT_FALLBACK;
	pfn = nexus_shared_pfn(vma, address);
	if (!IS_ALIGNED(pfn, 1UL << PMD_ORDER))
		return VM_FAULT_FALLBACK;
	return vmf_insert_pfn_pmd(vmf, pfn, false);
}
#endif

static const struct vm_operations_struct nexus_shared_vmops = {
	.fault = nexus_shared_fault,
#ifdef CONFIG_ARCH_SUPPORTS_PMD_PFNMAP
	.huge_fault = nexus_shared_huge_fault,
#endif
};

static unsigned long nexus_get_unmapped_area(struct file *file,
		unsigned long addr, unsigned long len, unsigned long pgoff,
		unsigned long flags)
{
#ifdef CONFIG_TRANSPARENT_HUGEPAGE
	/* Keep virtual alignment the same for both benchmark mapping forms. */
	if (pgoff == ((unsigned long)NEXUS_MAP_SHARED <<
		      (NEXUS_MAP_SHIFT - PAGE_SHIFT)))
		return thp_get_unmapped_area(file, addr, len, pgoff, flags);
#endif
	return mm_get_unmapped_area(current->mm, file, addr, len, pgoff, flags);
}

static int nexus_mmap(struct file *file, struct vm_area_struct *vma)
{
	struct nexus_dev *vd = nexus_of(file);
	unsigned long len = vma->vm_end - vma->vm_start;
	phys_addr_t start;
	u64 size;

	/* The low bits of the offset must be zero: a mapping starts at its region. */
	switch ((u64)vma->vm_pgoff << PAGE_SHIFT) {
	case (u64)NEXUS_MAP_OWN << NEXUS_MAP_SHIFT:
		start = vd->ctrl;
		size = vd->sizes.ctrl;
		break;
	case (u64)NEXUS_MAP_PEER << NEXUS_MAP_SHIFT:
		/*
		 * The peer's control region is read-only. KVM enforces that
		 * whatever the guest does; refusing here turns a write into
		 * a fault instead of a write that is silently dropped.
		 * Without VM_MAYWRITE, mprotect() cannot add PROT_WRITE.
		 */
		if (vma->vm_flags & VM_WRITE)
			return -EACCES;
		vm_flags_clear(vma, VM_MAYWRITE);
		start = vd->ctrl + vd->sizes.ctrl;
		size = vd->sizes.ctrl;
		break;
	case (u64)NEXUS_MAP_SHARED << NEXUS_MAP_SHIFT:
		start = vd->shared;
		size = vd->sizes.shared;
		break;
	default:
		return -EINVAL;
	}
	/* A private mapping would give copies of the pages, not the region. */
	if (!(vma->vm_flags & VM_MAYSHARE) || len > size)
		return -EINVAL;
	/* Device memory backed by host RAM: mapped cached, like RAM. */
	if (((u64)vma->vm_pgoff << PAGE_SHIFT) ==
	    ((u64)NEXUS_MAP_SHARED << NEXUS_MAP_SHIFT)) {
		vm_flags_set(vma, VM_IO | VM_PFNMAP | VM_DONTEXPAND | VM_DONTDUMP);
		vma->vm_private_data = vd;
		vma->vm_ops = &nexus_shared_vmops;
		return 0;
	}
	return remap_pfn_range(vma, vma->vm_start, PHYS_PFN(start), len,
			       vma->vm_page_prot);
}

static const struct file_operations nexus_fops = {
	.owner = THIS_MODULE,
	.read = nexus_read,
	.poll = nexus_poll,
	.unlocked_ioctl = nexus_ioctl,
	.mmap = nexus_mmap,
	.get_unmapped_area = nexus_get_unmapped_area,
	.llseek = noop_llseek,
};

static int nexus_probe(struct pci_dev *pdev, const struct pci_device_id *id)
{
	struct nexus_dev *vd;
	int ret;

	vd = devm_kzalloc(&pdev->dev, sizeof(*vd), GFP_KERNEL);
	if (!vd)
		return -ENOMEM;
	ret = pcim_enable_device(pdev);
	if (ret)
		return ret;
	vd->regs = pcim_iomap_region(pdev, NEXUS_BAR_REGS, KBUILD_MODNAME);
	if (IS_ERR(vd->regs))
		return PTR_ERR(vd->regs);

	vd->sizes.ctrl = readq(vd->regs + NEXUS_REG_CTRL_SIZE);
	vd->sizes.shared = readq(vd->regs + NEXUS_REG_SHARED_SIZE);
	vd->ctrl = pci_resource_start(pdev, NEXUS_BAR_CTRL);
	vd->shared = pci_resource_start(pdev, NEXUS_BAR_SHARED);
	/* The device is the hypervisor, but a bad size must not map past a BAR. */
	if (2 * vd->sizes.ctrl > pci_resource_len(pdev, NEXUS_BAR_CTRL) ||
	    vd->sizes.shared > pci_resource_len(pdev, NEXUS_BAR_SHARED))
		return dev_err_probe(&pdev->dev, -EINVAL,
				     "region sizes exceed the BARs\n");

	memcpy(vd->name, "nexus-", sizeof("nexus-") - 1);
	memcpy_fromio(vd->name + sizeof("nexus-") - 1, vd->regs + NEXUS_REG_ID, NEXUS_ID_LEN - 1);
	init_waitqueue_head(&vd->wait);

	ret = pci_alloc_irq_vectors(pdev, 1, 1, PCI_IRQ_MSIX);
	if (ret < 0)
		return ret;
	ret = devm_request_irq(&pdev->dev, pci_irq_vector(pdev, 0), nexus_irq,
			       0, vd->name, vd);
	if (ret)
		return ret;

	vd->misc.minor = MISC_DYNAMIC_MINOR;
	vd->misc.name = vd->name;
	vd->misc.fops = &nexus_fops;
	vd->misc.parent = &pdev->dev;
	pci_set_drvdata(pdev, vd);
	return misc_register(&vd->misc);
}

/*
 * shortcut: an open descriptor does not keep the device alive across an
 * unbind; add a reference count if endpoints are ever removed while in use.
 */
static void nexus_remove(struct pci_dev *pdev)
{
	struct nexus_dev *vd = pci_get_drvdata(pdev);

	misc_deregister(&vd->misc);
}

static const struct pci_device_id nexus_ids[] = {
	{ PCI_DEVICE(NEXUS_PCI_VENDOR, NEXUS_PCI_DEVICE) },
	{ }
};
MODULE_DEVICE_TABLE(pci, nexus_ids);

static struct pci_driver nexus_driver = {
	.name = KBUILD_MODNAME,
	.id_table = nexus_ids,
	.probe = nexus_probe,
	.remove = nexus_remove,
};
module_pci_driver(nexus_driver);

MODULE_DESCRIPTION("Nexus channel endpoint");
MODULE_LICENSE("GPL");
