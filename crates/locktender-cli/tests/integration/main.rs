//! One test binary: every extra one links the whole workspace again.

#[cfg(unix)]
mod daemon_lifecycle;
mod fixture;
mod linear_landing;
