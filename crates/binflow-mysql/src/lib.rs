//! MySQL binlog file reader and live replication transport adapter for binflow.

pub fn core_version() -> &'static str {
    binflow_core::CORE_VERSION
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reexports_core_version() {
        assert!(!core_version().is_empty());
    }
}
