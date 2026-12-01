// Network/compiler code has no PostgreSQL API dependency. Compile these exact
// source modules in a standalone test binary so their #[test] cases execute
// without loading a PostgreSQL backend or linking the extension's C entry points.
#![allow(dead_code)]
#[path = "../src/admission.rs"]
mod admission;
#[path = "../src/delivery.rs"]
mod delivery;
#[path = "../src/io.rs"]
mod io;
#[path = "../src/plan.rs"]
mod plan;
#[path = "../src/security.rs"]
mod security;
