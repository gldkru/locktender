//! One test binary: every extra one links the whole workspace again.

#[cfg(unix)]
mod daemon_shutdown;
mod fixture;
mod linear_landing;
