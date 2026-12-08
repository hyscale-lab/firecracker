/* SPDX-License-Identifier: GPL-2.0 OR Apache-2.0 */
/*
 * Nexus channel layout: the C side of src/nexus-channel/src/layout.rs.
 * Both files assert the same sizes and offsets; change them together.
 *
 * A channel has two endpoints. Each owns one control region, which its peer
 * maps read-only, and both share a data area. A control region is
 *
 *	struct nexus_ctrl				at offset 0
 *	struct nexus_desc submission[ring_len]		at NEXUS_RING_OFFSET
 *	struct nexus_desc completion[ring_len]		after the submission ring
 *
 * ring_len is a power of two and, like the region sizes, a parameter of the
 * channel. A ring index is free-running and wraps at 2^32; entry i is in
 * slot i & (ring_len - 1).
 */
#ifndef NEXUS_CHANNEL_H
#define NEXUS_CHANNEL_H

#include <linux/ioctl.h>
#include <linux/types.h>
#ifdef __KERNEL__
#include <linux/stddef.h>
#else
#include <stddef.h>
#endif

#define NEXUS_DESC_SIZE	64
#define NEXUS_PAYLOAD_LEN	40
#define NEXUS_RING_OFFSET	64

/* nexus_desc.flags: the body continues in the next submission. */
#define NEXUS_DESC_MORE	1

/* A submission names a chunk of the data area; a completion returns credit. */
struct nexus_desc {
	__u64 offset;	/* submission: start of the chunk in the data area */
	__u32 len;	/* submission: length of the chunk */
	__u32 credit;	/* completion: bytes the submitter may reuse */
	__u32 flags;	/* submission: NEXUS_DESC_MORE; other bits ignored */
	__u32 pad;	/* ignored */
	__u8 payload[NEXUS_PAYLOAD_LEN]; /* opaque to the channel */
};

/* Header of a control region. Only the owner writes it. */
struct nexus_ctrl {
	__u32 sub_tail;	 /* submissions the owner has published */
	__u32 comp_tail; /* completions the owner has published */
	/*
	 * Zero while the owner is awake. Otherwise it is blocked or about to
	 * block, and the value differs from that of its previous sleep.
	 */
	__u32 sleeping;
};

/* Bytes a control region needs for rings of ring_len descriptors. */
#define NEXUS_CTRL_LEN(ring_len) \
	(NEXUS_RING_OFFSET + 2 * (size_t)(ring_len) * NEXUS_DESC_SIZE)

_Static_assert(sizeof(struct nexus_desc) == NEXUS_DESC_SIZE, "desc size");
_Static_assert(offsetof(struct nexus_desc, offset) == 0, "desc.offset");
_Static_assert(offsetof(struct nexus_desc, len) == 8, "desc.len");
_Static_assert(offsetof(struct nexus_desc, credit) == 12, "desc.credit");
_Static_assert(offsetof(struct nexus_desc, flags) == 16, "desc.flags");
_Static_assert(offsetof(struct nexus_desc, payload) == 24, "desc.payload");
_Static_assert(offsetof(struct nexus_ctrl, sub_tail) == 0, "ctrl.sub_tail");
_Static_assert(offsetof(struct nexus_ctrl, comp_tail) == 4, "ctrl.comp_tail");
_Static_assert(offsetof(struct nexus_ctrl, sleeping) == 8, "ctrl.sleeping");
_Static_assert(sizeof(struct nexus_ctrl) <= NEXUS_RING_OFFSET, "ctrl size");

/*
 * The channel device, one per endpoint: a PCI device of Firecracker, driven
 * by nexus_channel.c. src/vmm/src/devices/nexus/mod.rs has the same
 * numbers. The device never moves its BARs.
 *
 *	BAR 0	registers below, MSI-X table and pending bits; trapped
 *	BAR 2	the endpoint's control region and, right after it, the
 *		peer's, which the guest cannot write
 *	BAR 4	the shared region: the data area, or a wire buffer
 */
#define NEXUS_PCI_VENDOR	0x1234
#define NEXUS_PCI_DEVICE	0x5658

#define NEXUS_BAR_REGS		0
#define NEXUS_BAR_CTRL		2
#define NEXUS_BAR_SHARED	4

#define NEXUS_REG_CTRL_SIZE	0x00	/* u64, read-only: bytes of one control region */
#define NEXUS_REG_SHARED_SIZE	0x08	/* u64, read-only: bytes of the shared region */
#define NEXUS_REG_DOORBELL	0x10	/* u32, write-only: any write wakes the peer */
#define NEXUS_REG_ID		0x40	/* read-only: the endpoint's id, NUL padded */
#define NEXUS_ID_LEN		64	/* including at least one NUL */

/*
 * Driver interface: one character device per endpoint, /dev/nexus-<id>.
 * poll() reports it readable once the peer has rung its doorbell; a read of
 * 8 bytes returns the number of doorbells since the last read and clears it.
 */
struct nexus_sizes {
	__u64 ctrl;	/* bytes of one control region */
	__u64 shared;	/* bytes of the shared region */
};

#define NEXUS_IOC_DOORBELL	_IO('V', 0)	/* wake the peer */
#define NEXUS_IOC_SIZES	_IOR('V', 1, struct nexus_sizes)

/* mmap() offset of a region: its number shifted by NEXUS_MAP_SHIFT. */
#define NEXUS_MAP_SHIFT	40
#define NEXUS_MAP_OWN		0	/* the endpoint's control region */
#define NEXUS_MAP_PEER		1	/* the peer's; PROT_WRITE is refused */
#define NEXUS_MAP_SHARED	2	/* the shared region */

#endif /* NEXUS_CHANNEL_H */
