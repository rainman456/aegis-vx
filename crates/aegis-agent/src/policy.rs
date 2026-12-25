//! Keep lifecycle events, slow lock acquisitions and every sixteenth normal write.
//! Only the trusted program below is loaded. Events provide data, never bytecode.
#[cfg(any(test, not(feature = "bpftime")))]
fn reference([kind, seq, wait_us]: [u64; 3]) -> bool {
    kind != 1 || seq.is_multiple_of(16) || wait_us >= 1000
}

#[cfg(not(feature = "bpftime"))]
pub struct Policy;
#[cfg(not(feature = "bpftime"))]
impl Policy {
    pub fn new() -> anyhow::Result<Self> {
        Ok(Self)
    }
    pub fn keep(&mut self, fields: [u64; 3]) -> anyhow::Result<bool> {
        Ok(reference(fields))
    }
}

#[cfg(feature = "bpftime")]
pub use native::Policy;

#[cfg(feature = "bpftime")]
mod native {
    use anyhow::{ensure, Context, Result};
    use std::ffi::{c_char, c_void};
    use std::ptr::NonNull;
    #[cfg(not(target_endian = "little"))]
    compile_error!("the bpftime event filter requires little endian register encoding");
    #[repr(C)]
    struct Insn(u8, u8, i16, i32);
    const CODE: [Insn; 10] = [
        Insn(0xb7, 0, 0, 1),     // r0 = keep
        Insn(0x79, 0x12, 0, 0),  // r2 = kind
        Insn(0x55, 2, 6, 1),     // lifecycle -> exit
        Insn(0x79, 0x12, 16, 0), // r2 = wait_us
        Insn(0x35, 2, 4, 1000),  // slow -> exit
        Insn(0x79, 0x12, 8, 0),  // r2 = sequence
        Insn(0x57, 2, 0, 15),
        Insn(0x15, 2, 1, 0), // sample -> exit
        Insn(0xb7, 0, 0, 0),
        Insn(0x95, 0, 0, 0),
    ];
    unsafe extern "C" {
        fn ebpf_create(name: *const c_char) -> *mut c_void;
        fn ebpf_destroy(vm: *mut c_void);
        fn ebpf_load(vm: *mut c_void, code: *const u8, len: u32, error: *mut *mut c_char) -> i32;
        fn ebpf_exec(vm: *const c_void, mem: *mut c_void, len: usize, out: *mut u64) -> i32;
    }
    pub struct Policy(NonNull<c_void>);
    impl Policy {
        pub fn new() -> Result<Self> {
            // SAFETY: pinned vm-core C ABI, static NUL-terminated name and aligned
            // read-only bytecode. The optional diagnostic slot may be null.
            let vm = Self(
                NonNull::new(unsafe { ebpf_create(c"ubpf".as_ptr()) })
                    .context("bpftime allocation failed")?,
            );
            let rc = unsafe {
                ebpf_load(
                    vm.0.as_ptr(),
                    CODE.as_ptr().cast(),
                    std::mem::size_of_val(&CODE) as u32,
                    std::ptr::null_mut(),
                )
            };
            ensure!(rc == 0, "bpftime program load failed ({rc})");
            Ok(vm)
        }
        pub fn keep(&mut self, mut fields: [u64; 3]) -> Result<bool> {
            let mut out = 0;
            // SAFETY: the VM stays on one task. Input and result are live and
            // disjoint for this synchronous call. The program has no helpers.
            let rc =
                unsafe { ebpf_exec(self.0.as_ptr(), fields.as_mut_ptr().cast(), 24, &mut out) };
            ensure!(rc == 0 && out <= 1, "bpftime execution failed ({rc})");
            Ok(out == 1)
        }
    }
    impl Drop for Policy {
        fn drop(&mut self) {
            // SAFETY: this non-cloneable instance exclusively owns the handle.
            unsafe { ebpf_destroy(self.0.as_ptr()) }
        }
    }
}

#[test]
fn filter_matches_reference() {
    let mut policy = Policy::new().unwrap();
    for kind in 0..=2 {
        for n in (0..=256).chain([u64::MAX]) {
            for t in [0, 999, 1000, u64::MAX] {
                let fields = [kind, n, t];
                assert_eq!(
                    policy.keep(fields).unwrap(),
                    reference(fields),
                    "{fields:?}"
                );
            }
        }
    }
}
