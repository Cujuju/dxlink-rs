//! Separate test binary so allocator instrumentation cannot affect timings.
use super::black_box;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

#[global_allocator]
static ALLOCATOR: Counting = Counting;
struct Counting;
thread_local! {
    static COUNTS: Cell<(usize,usize)> = const { Cell::new((0,0)) };
}
fn record(bytes: usize) {
    COUNTS.with(|c| {
        let (calls, total) = c.get();
        c.set((calls + 1, total + bytes));
    });
}

// SAFETY: forward every operation to System with the original pointer and layout.
// The const-initialized thread-local counters neither allocate nor run destructors.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

pub(super) fn measure<T>(name: &str, mut run: impl FnMut() -> T) {
    black_box(run());
    COUNTS.set((0, 0));
    black_box(run());
    let (calls, bytes) = COUNTS.get();
    println!("{name:24} {calls:>6} calls {bytes:>9} B");
}
