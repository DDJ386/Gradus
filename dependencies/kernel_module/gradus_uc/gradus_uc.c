// SPDX-License-Identifier: GPL-2.0
// Single-machine Gradus benchmark device for Linux x86-64. All processes
// mapping the device see the same DRAM pages, using UC-minus or WC PAT.
#include <linux/miscdevice.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/mutex.h>
#include <linux/xarray.h>
#include <linux/slab.h>
#include <asm/set_memory.h>

#define CHUNK_PAGES 256
// cxlalloc uses three 32 GiB virtual ranges for small, large and huge objects.
#define REGION_MB (3UL * 32 * 1024)
static unsigned int allocated_mb;
// Read-only until unload. The direct map and every user mapping must agree.
static bool wc;
module_param(wc, bool, 0444);
MODULE_PARM_DESC(wc, "Use write-combining instead of UC-minus");
static int node = 2;
module_param(node, int, 0444);
MODULE_PARM_DESC(node, "NUMA node for SWCC pages, matching the benchmark allocator");
static unsigned int size_mb;
module_param(size_mb, uint, 0444);
MODULE_PARM_DESC(size_mb, "Maximum pinned memory in MiB, allocated on demand");

struct chunk {
    struct page *pages[CHUNK_PAGES];
};

static DEFINE_XARRAY(chunks);
static DEFINE_MUTEX(chunk_lock);

static void release_chunk(struct chunk *chunk, int count) {
    // Never return pages with a non-default PAT type to the buddy allocator.
    if (WARN_ON(set_pages_array_wb(chunk->pages, count)))
        return;
    while (count)
        __free_page(chunk->pages[--count]);
    kfree(chunk);
}

static struct chunk *get_chunk(unsigned long index) {
    struct chunk *chunk;
    int i;

    mutex_lock(&chunk_lock);
    chunk = xa_load(&chunks, index);
    if (chunk)
        goto out;
    if (allocated_mb >= size_mb)
        goto out;
    chunk = kmalloc(sizeof(*chunk), GFP_KERNEL);
    if (!chunk)
        goto out;
    for (i = 0; i < CHUNK_PAGES; i++) {
        chunk->pages[i] = alloc_pages_node(node, GFP_KERNEL | __GFP_ZERO | __GFP_NORETRY | __GFP_THISNODE, 0);
        if (!chunk->pages[i]) {
            while (i)
                __free_page(chunk->pages[--i]);
            kfree(chunk);
            chunk = NULL;
            goto out;
        }
    }
    if ((wc ? set_pages_array_wc(chunk->pages, CHUNK_PAGES) : set_pages_array_uc(chunk->pages, CHUNK_PAGES))
        || xa_insert(&chunks, index, chunk, GFP_KERNEL)) {
        release_chunk(chunk, CHUNK_PAGES);
        chunk = NULL;
    } else {
        allocated_mb++;
    }
out:
    mutex_unlock(&chunk_lock);
    return chunk;
}

static vm_fault_t gradus_fault(struct vm_fault *vmf) {
    unsigned long index = vmf->pgoff / CHUNK_PAGES;
    struct chunk *chunk;

    if (index >= REGION_MB)
        return VM_FAULT_SIGBUS;
    // Chunks remain pinned until the final mapping closes and module unloads.
    chunk = xa_load(&chunks, index);
    if (!chunk)
        chunk = get_chunk(index);
    if (!chunk)
        return VM_FAULT_OOM;
    return vmf_insert_page(vmf->vma, vmf->address, chunk->pages[vmf->pgoff % CHUNK_PAGES]);
}

static const struct vm_operations_struct gradus_vm_ops = {
    .fault = gradus_fault,
};

static int gradus_mmap(struct file *file, struct vm_area_struct *vma) {
    if (!(vma->vm_flags & VM_SHARED) || vma->vm_pgoff || vma_pages(vma) > REGION_MB * CHUNK_PAGES)
        return -EINVAL;
    vma->vm_flags |= VM_MIXEDMAP | VM_DONTEXPAND | VM_DONTDUMP;
    vma->vm_page_prot = wc ? pgprot_writecombine(vma->vm_page_prot) : pgprot_noncached(vma->vm_page_prot);
    vma->vm_ops = &gradus_vm_ops;
    return 0;
}

static const struct file_operations gradus_ops = {
    .owner = THIS_MODULE,
    .mmap = gradus_mmap,
};

static struct miscdevice gradus_device = {
    .minor = MISC_DYNAMIC_MINOR,
    .name = "gradus_uc",
    .fops = &gradus_ops,
    .mode = 0600,
};

static int __init gradus_init(void) {
    BUILD_BUG_ON(PAGE_SIZE != 4096);
    if (!size_mb || size_mb > REGION_MB || node < 0 || node >= MAX_NUMNODES || !node_state(node, N_MEMORY))
        return -EINVAL;
    return misc_register(&gradus_device);
}

static void __exit gradus_exit(void) {
    struct chunk *chunk;
    unsigned long index;

    misc_deregister(&gradus_device);
    xa_for_each(&chunks, index, chunk)
        release_chunk(chunk, CHUNK_PAGES);
    xa_destroy(&chunks);
}

module_init(gradus_init);
module_exit(gradus_exit);
MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("Gradus shared uncached DRAM benchmark region");
