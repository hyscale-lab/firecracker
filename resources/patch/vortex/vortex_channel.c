// SPDX-License-Identifier: GPL-2.0
/*
 * Vortex channel endpoint: a character device per channel device of
 * Firecracker. mmap() gives the three regions, poll() and read() the wakeups
 * from the peer, and an ioctl rings the peer's doorbell. The driver moves no
 * data and does not look at the rings; vortex_channel.h has the interface.
 */
#include <linux/atomic.h>
#include <linux/fs.h>
#include <linux/interrupt.h>
#include <linux/io.h>
#include <linux/miscdevice.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/pci.h>
#include <linux/poll.h>
#include <linux/uaccess.h>
#include <linux/wait.h>

#include "vortex_channel.h"

struct vortex_dev {
	struct miscdevice misc;
	char name[sizeof("vortex-") + VORTEX_ID_LEN];
	void __iomem *regs;
	phys_addr_t ctrl, shared;	/* guest physical start of BAR 2 and 4 */
	struct vortex_sizes sizes;
	wait_queue_head_t wait;
	atomic64_t wakeups;		/* interrupts since the last read() */
};

static struct vortex_dev *vortex_of(struct file *file)
{
	/* misc_open() left the miscdevice in private_data. */
	return container_of(file->private_data, struct vortex_dev, misc);
}

static irqreturn_t vortex_irq(int irq, void *data)
{
	struct vortex_dev *vd = data;

	atomic64_inc(&vd->wakeups);
	wake_up_interruptible(&vd->wait);
	return IRQ_HANDLED;
}

/* As an eventfd: 8 bytes, the count since the last read, which it clears. */
static ssize_t vortex_read(struct file *file, char __user *buf, size_t len,
			   loff_t *pos)
{
	struct vortex_dev *vd = vortex_of(file);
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

static __poll_t vortex_poll(struct file *file, poll_table *wait)
{
	struct vortex_dev *vd = vortex_of(file);

	poll_wait(file, &vd->wait, wait);
	return atomic64_read(&vd->wakeups) ? EPOLLIN | EPOLLRDNORM : 0;
}

static long vortex_ioctl(struct file *file, unsigned int cmd, unsigned long arg)
{
	struct vortex_dev *vd = vortex_of(file);

	switch (cmd) {
	case VORTEX_IOC_DOORBELL:
		/* KVM turns this write into the peer's wakeup event. */
		iowrite32(1, vd->regs + VORTEX_REG_DOORBELL);
		return 0;
	case VORTEX_IOC_SIZES:
		return copy_to_user((void __user *)arg, &vd->sizes,
				    sizeof(vd->sizes)) ? -EFAULT : 0;
	}
	return -ENOTTY;
}

static int vortex_mmap(struct file *file, struct vm_area_struct *vma)
{
	struct vortex_dev *vd = vortex_of(file);
	unsigned long len = vma->vm_end - vma->vm_start;
	phys_addr_t start;
	u64 size;

	/* The low bits of the offset must be zero: a mapping starts at its region. */
	switch ((u64)vma->vm_pgoff << PAGE_SHIFT) {
	case (u64)VORTEX_MAP_OWN << VORTEX_MAP_SHIFT:
		start = vd->ctrl;
		size = vd->sizes.ctrl;
		break;
	case (u64)VORTEX_MAP_PEER << VORTEX_MAP_SHIFT:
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
	case (u64)VORTEX_MAP_SHARED << VORTEX_MAP_SHIFT:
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
	return remap_pfn_range(vma, vma->vm_start, PHYS_PFN(start), len,
			       vma->vm_page_prot);
}

static const struct file_operations vortex_fops = {
	.owner = THIS_MODULE,
	.read = vortex_read,
	.poll = vortex_poll,
	.unlocked_ioctl = vortex_ioctl,
	.mmap = vortex_mmap,
	.llseek = noop_llseek,
};

static int vortex_probe(struct pci_dev *pdev, const struct pci_device_id *id)
{
	struct vortex_dev *vd;
	int ret;

	vd = devm_kzalloc(&pdev->dev, sizeof(*vd), GFP_KERNEL);
	if (!vd)
		return -ENOMEM;
	ret = pcim_enable_device(pdev);
	if (ret)
		return ret;
	vd->regs = pcim_iomap_region(pdev, VORTEX_BAR_REGS, KBUILD_MODNAME);
	if (IS_ERR(vd->regs))
		return PTR_ERR(vd->regs);

	vd->sizes.ctrl = readq(vd->regs + VORTEX_REG_CTRL_SIZE);
	vd->sizes.shared = readq(vd->regs + VORTEX_REG_SHARED_SIZE);
	vd->ctrl = pci_resource_start(pdev, VORTEX_BAR_CTRL);
	vd->shared = pci_resource_start(pdev, VORTEX_BAR_SHARED);
	/* The device is the hypervisor, but a bad size must not map past a BAR. */
	if (2 * vd->sizes.ctrl > pci_resource_len(pdev, VORTEX_BAR_CTRL) ||
	    vd->sizes.shared > pci_resource_len(pdev, VORTEX_BAR_SHARED))
		return dev_err_probe(&pdev->dev, -EINVAL,
				     "region sizes exceed the BARs\n");

	memcpy(vd->name, "vortex-", 7);
	memcpy_fromio(vd->name + 7, vd->regs + VORTEX_REG_ID, VORTEX_ID_LEN - 1);
	init_waitqueue_head(&vd->wait);

	ret = pci_alloc_irq_vectors(pdev, 1, 1, PCI_IRQ_MSIX);
	if (ret < 0)
		return ret;
	ret = devm_request_irq(&pdev->dev, pci_irq_vector(pdev, 0), vortex_irq,
			       0, vd->name, vd);
	if (ret)
		return ret;

	vd->misc.minor = MISC_DYNAMIC_MINOR;
	vd->misc.name = vd->name;
	vd->misc.fops = &vortex_fops;
	vd->misc.parent = &pdev->dev;
	pci_set_drvdata(pdev, vd);
	return misc_register(&vd->misc);
}

/*
 * shortcut: an open descriptor does not keep the device alive across an
 * unbind; add a reference count if endpoints are ever removed while in use.
 */
static void vortex_remove(struct pci_dev *pdev)
{
	struct vortex_dev *vd = pci_get_drvdata(pdev);

	misc_deregister(&vd->misc);
}

static const struct pci_device_id vortex_ids[] = {
	{ PCI_DEVICE(VORTEX_PCI_VENDOR, VORTEX_PCI_DEVICE) },
	{ }
};
MODULE_DEVICE_TABLE(pci, vortex_ids);

static struct pci_driver vortex_driver = {
	.name = KBUILD_MODNAME,
	.id_table = vortex_ids,
	.probe = vortex_probe,
	.remove = vortex_remove,
};
module_pci_driver(vortex_driver);

MODULE_DESCRIPTION("Vortex channel endpoint");
MODULE_LICENSE("GPL");
