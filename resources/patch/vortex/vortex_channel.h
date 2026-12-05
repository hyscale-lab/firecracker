/* SPDX-License-Identifier: GPL-2.0 OR Apache-2.0 */
/*
 * Vortex channel layout: the C side of src/vortex-channel/src/layout.rs.
 * Both files assert the same sizes and offsets; change them together.
 *
 * A channel has two endpoints. Each owns one control region, which its peer
 * maps read-only, and both share a data area. A control region is
 *
 *	struct vortex_ctrl				at offset 0
 *	struct vortex_desc submission[ring_len]		at VORTEX_RING_OFFSET
 *	struct vortex_desc completion[ring_len]		after the submission ring
 *
 * ring_len is a power of two and, like the region sizes, a parameter of the
 * channel. A ring index is free-running and wraps at 2^32; entry i is in
 * slot i & (ring_len - 1).
 */
#ifndef VORTEX_CHANNEL_H
#define VORTEX_CHANNEL_H

#include <linux/types.h>
#ifdef __KERNEL__
#include <linux/stddef.h>
#else
#include <stddef.h>
#endif

#define VORTEX_DESC_SIZE	64
#define VORTEX_PAYLOAD_LEN	40
#define VORTEX_RING_OFFSET	64

/* vortex_desc.flags: the body continues in the next submission. */
#define VORTEX_DESC_MORE	1

/* A submission names a chunk of the data area; a completion returns credit. */
struct vortex_desc {
	__u64 offset;	/* submission: start of the chunk in the data area */
	__u32 len;	/* submission: length of the chunk */
	__u32 credit;	/* completion: bytes the submitter may reuse */
	__u32 flags;	/* submission: VORTEX_DESC_MORE; other bits ignored */
	__u32 pad;	/* ignored */
	__u8 payload[VORTEX_PAYLOAD_LEN]; /* opaque to the channel */
};

/* Header of a control region. Only the owner writes it. */
struct vortex_ctrl {
	__u32 sub_tail;	 /* submissions the owner has published */
	__u32 comp_tail; /* completions the owner has published */
	/*
	 * Zero while the owner is awake. Otherwise it is blocked or about to
	 * block, and the value differs from that of its previous sleep.
	 */
	__u32 sleeping;
};

/* Bytes a control region needs for rings of ring_len descriptors. */
#define VORTEX_CTRL_LEN(ring_len) \
	(VORTEX_RING_OFFSET + 2 * (size_t)(ring_len) * VORTEX_DESC_SIZE)

_Static_assert(sizeof(struct vortex_desc) == VORTEX_DESC_SIZE, "desc size");
_Static_assert(offsetof(struct vortex_desc, offset) == 0, "desc.offset");
_Static_assert(offsetof(struct vortex_desc, len) == 8, "desc.len");
_Static_assert(offsetof(struct vortex_desc, credit) == 12, "desc.credit");
_Static_assert(offsetof(struct vortex_desc, flags) == 16, "desc.flags");
_Static_assert(offsetof(struct vortex_desc, payload) == 24, "desc.payload");
_Static_assert(offsetof(struct vortex_ctrl, sub_tail) == 0, "ctrl.sub_tail");
_Static_assert(offsetof(struct vortex_ctrl, comp_tail) == 4, "ctrl.comp_tail");
_Static_assert(offsetof(struct vortex_ctrl, sleeping) == 8, "ctrl.sleeping");
_Static_assert(sizeof(struct vortex_ctrl) <= VORTEX_RING_OFFSET, "ctrl size");

#endif /* VORTEX_CHANNEL_H */
