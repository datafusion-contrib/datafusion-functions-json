/// Creates external API `ScalarUDF` for an array UDF. Specifically, creates
///
/// Creates a singleton `ScalarUDF` of the `$udf_impl` function, a function named `$udf_fn_name`
/// which returns that singleton, and an `expr_fn` named `$expr_fn_name`.
///
/// This is used to ensure creating the list of `ScalarUDF` only happens once.
///
/// # Arguments
/// * `udf_impl`: name of the [`ScalarUDFImpl`]
/// * `expr_fn_name`: name of the `expr_fn` function to be created
/// * `udf_fn_name`: name of the function returning the `ScalarUDF`, by convention `<expr_fn_name>_udf`
/// * `arg`: 0 or more named arguments for the function
/// * `doc`: documentation string for the function
///
/// Copied mostly from, `/datafusion/functions-array/src/macros.rs`.
///
/// [`ScalarUDFImpl`]: datafusion_expr::ScalarUDFImpl
macro_rules! make_udf_function {
    ($udf_impl:ty, $expr_fn_name:ident, $udf_fn_name:ident, $($arg:ident)*, $doc:expr) => {
        #[doc = $doc]
        #[must_use] pub fn $expr_fn_name($($arg: datafusion_expr::Expr),*) -> datafusion_expr::Expr {
            datafusion_expr::Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                $udf_fn_name(),
                vec![$($arg),*],
            ))
        }

        /// `ScalarFunction` that returns a [`ScalarUDF`] for [`$udf_impl`]
        ///
        /// [`ScalarUDF`]: datafusion_expr::ScalarUDF
        pub fn $udf_fn_name() -> std::sync::Arc<datafusion_expr::ScalarUDF> {
            /// Singleton instance of [`$udf_impl`], ensures the UDF is only created once
            static INSTANCE: std::sync::OnceLock<std::sync::Arc<datafusion_expr::ScalarUDF>> =
                std::sync::OnceLock::new();
            INSTANCE
                .get_or_init(|| {
                    std::sync::Arc::new(datafusion_expr::ScalarUDF::new_from_impl(
                        <$udf_impl>::default(),
                    ))
                })
                .clone()
        }
    };
}

pub(crate) use make_udf_function;
