// Command agent orchestrates AI agents in g3d-termd sessions (Go: cmd/agent/main.go).

// A static musl build (the phone) allocates with mimalloc: with musl's own allocator,
// `agent bus run` (a thread per request) grew by about 15 MB an hour, in steps that never came
// back down, where a glibc build serving the same requests stays near 50 MB.
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    if let Err(err) = agent::cli::execute() {
        std::process::exit(agent::cli::exit::exit_code(&err));
    }
}
