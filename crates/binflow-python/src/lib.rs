//! PyO3 Python bindings for binflow.

use pyo3::prelude::*;

#[pyfunction]
fn _native_version() -> &'static str {
    binflow_mysql::core_version()
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(_native_version, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_version_matches_core() {
        assert_eq!(_native_version(), binflow_core::CORE_VERSION);
    }
}
