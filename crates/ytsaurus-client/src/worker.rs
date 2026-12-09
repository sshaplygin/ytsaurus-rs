//! A check that a cluster node can run a binary.
//!
//! [`Client::upload_current_exe`](crate::Client::upload_current_exe) uploads
//! the executable of the current process. Frequently a node cannot run that
//! executable. A launcher from a build on macOS is Mach-O. A launcher from a
//! build on the Linux of a developer has a dynamic link to a libc that the
//! node does not have. The two stop on the node after some minutes, and the
//! error names not one of the two causes.
//!
//! Thus the client reads the header before the upload. The code reads a
//! small number of ELF bytes and is not a parser. The bytes are sufficient to
//! find if the file is "Linux x86-64, no interpreter" or a different file.
//! Reference: the ELF-64 header, `e_ident` / `e_machine` / the program header
//! table.

/// Makes sure that the binary is a little-endian 64-bit ELF for x86-64 with
/// no interpreter. If it is not, the error gives the cause.
pub(crate) fn check_worker_binary(bytes: &[u8]) -> Result<(), String> {
    /// Offsets and constants from the ELF-64 header.
    const HEADER_LEN: usize = 64;
    const MAGIC: &[u8] = b"\x7fELF";
    const CLASS_64: u8 = 2;
    const DATA_LITTLE_ENDIAN: u8 = 1;
    const MACHINE_X86_64: u16 = 0x3E;
    const PT_INTERP: u32 = 3;

    if bytes.len() < HEADER_LEN || &bytes[..4] != MAGIC {
        return Err(
            "it is not an ELF binary, so a Linux node cannot exec it. Build the worker \
             with scripts/build-worker.sh (cargo build --target x86_64-unknown-linux-musl) \
             and upload that with upload_worker"
                .to_owned(),
        );
    }

    if bytes[4] != CLASS_64 || bytes[5] != DATA_LITTLE_ENDIAN {
        return Err("it is not a little-endian 64-bit ELF binary".to_owned());
    }

    let machine = u16::from_le_bytes([bytes[18], bytes[19]]);
    if machine != MACHINE_X86_64 {
        return Err(format!(
            "it is built for ELF machine {machine:#x}, not x86-64 ({MACHINE_X86_64:#x}); \
             YTsaurus nodes are x86-64"
        ));
    }

    if has_segment(bytes, PT_INTERP) {
        return Err(
            "it is dynamically linked: it names an interpreter, and a node has neither \
             your loader nor your libc. Build it static — the musl target does this by \
             default"
                .to_owned(),
        );
    }

    Ok(())
}

/// Tells if the program header table contains a segment of this type.
///
/// Returns `false`, not an error, for a table that does not fit the file.
/// This function is a basic check before an upload, not a linter. It cannot
/// read a header that is not in the file. It is better to let the node make
/// the decision than to refuse the binary because of that header.
fn has_segment(bytes: &[u8], segment_type: u32) -> bool {
    let offset = usize::try_from(u64::from_le_bytes(
        bytes[0x20..0x28].try_into().expect("64 bytes were checked"),
    ))
    .unwrap_or(usize::MAX);
    let entry_size = usize::from(u16::from_le_bytes([bytes[0x36], bytes[0x37]]));
    let count = usize::from(u16::from_le_bytes([bytes[0x38], bytes[0x39]]));

    if entry_size < 4 {
        return false;
    }

    (0..count).any(|i| {
        // The code does a check of each step. `e_phoff` and `e_phnum` come
        // from the disk and can have all possible values. An overflow here
        // is a panic in the launcher for a file that the launcher only
        // examined.
        let Some(start) = i
            .checked_mul(entry_size)
            .and_then(|at| offset.checked_add(at))
        else {
            return false;
        };
        let Some(end) = start.checked_add(4) else {
            return false;
        };

        bytes.get(start..end).is_some_and(|field| {
            u32::from_le_bytes(field.try_into().expect("four bytes")) == segment_type
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal ELF-64 header for `machine`: little-endian, one program header
    /// for each type in `segments` immediately after the header.
    fn elf(machine: u16, segments: &[u32]) -> Vec<u8> {
        const PH_SIZE: usize = 56;
        let mut out = vec![0_u8; 64];

        out[..4].copy_from_slice(b"\x7fELF");
        out[4] = 2; // ELF64
        out[5] = 1; // little endian
        out[18..20].copy_from_slice(&machine.to_le_bytes());
        out[0x20..0x28].copy_from_slice(&64_u64.to_le_bytes()); // e_phoff
        out[0x36..0x38].copy_from_slice(&(PH_SIZE as u16).to_le_bytes()); // e_phentsize
        out[0x38..0x3A].copy_from_slice(&(segments.len() as u16).to_le_bytes()); // e_phnum

        for segment in segments {
            let mut header = vec![0_u8; PH_SIZE];
            header[..4].copy_from_slice(&segment.to_le_bytes());
            out.extend_from_slice(&header);
        }
        out
    }

    #[test]
    fn a_static_linux_x86_64_binary_is_accepted() {
        // PT_LOAD (1) and PT_GNU_STACK (0x6474e551), no PT_INTERP.
        assert_eq!(
            check_worker_binary(&elf(0x3E, &[1, 1, 0x6474_e551])),
            Ok(())
        );
    }

    #[test]
    fn a_dynamically_linked_binary_is_refused() {
        let err = check_worker_binary(&elf(0x3E, &[1, 3, 1])).expect_err("PT_INTERP must fail");
        assert!(err.contains("dynamically linked"), "{err}");
    }

    #[test]
    fn a_mach_o_binary_is_refused() {
        // The Mach-O magic, which a launcher from a build on macOS has.
        let mut mach_o = vec![0_u8; 128];
        mach_o[..4].copy_from_slice(&0xFEED_FACF_u32.to_le_bytes());

        let err = check_worker_binary(&mach_o).expect_err("Mach-O must fail");
        assert!(err.contains("not an ELF binary"), "{err}");
        assert!(
            err.contains("build-worker.sh"),
            "the error must say what to do"
        );
    }

    #[test]
    fn an_aarch64_binary_is_refused() {
        // A Linux ELF from a build on an arm64 machine: the format is
        // correct and the machine is incorrect.
        let err = check_worker_binary(&elf(0xB7, &[1])).expect_err("aarch64 must fail");
        assert!(err.contains("x86-64"), "{err}");
    }

    #[test]
    fn a_shell_script_is_refused() {
        let err = check_worker_binary(b"#!/bin/sh\nexec ./worker\n").expect_err("must fail");
        assert!(err.contains("not an ELF binary"), "{err}");
    }

    #[test]
    fn a_truncated_program_header_table_does_not_panic() {
        // The header gives 20 program headers and the file has none. The
        // node can make the last decision. The launcher must not panic.
        let mut truncated = elf(0x3E, &[]);
        truncated[0x38..0x3A].copy_from_slice(&20_u16.to_le_bytes());
        assert_eq!(check_worker_binary(&truncated), Ok(()));
    }

    #[test]
    fn an_absurd_program_header_offset_does_not_panic() {
        let mut absurd = elf(0x3E, &[1]);
        absurd[0x20..0x28].copy_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(check_worker_binary(&absurd), Ok(()));
    }
}
