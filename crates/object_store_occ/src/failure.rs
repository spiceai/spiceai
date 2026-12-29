/*
Copyright 2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Tells an object store that could not be reached from one that refused.

use std::error::Error;

/// Whether `error`, or an error that caused it, is an object store request that a
/// retry can clear: the store could not be reached, timed out, or answered with a
/// server error. A store that refused the credentials, the request, or the
/// configuration is not, so that failure is reported at once.
#[must_use]
pub fn is_transient_object_store_failure(error: &(dyn Error + 'static)) -> bool {
    !is_denied_io(error)
        && causes(error)
            .find_map(|error| error.downcast_ref::<object_store::Error>())
            .is_some_and(|error| {
                matches!(
                    error,
                    object_store::Error::Generic { .. } | object_store::Error::JoinError { .. }
                )
            })
}

/// Whether `error`, or an error that caused it, is a local file operation the
/// filesystem refused: a directory without write permission, or a read-only
/// filesystem. A local store reports one as a generic store error.
fn is_denied_io(error: &(dyn Error + 'static)) -> bool {
    is_caused_by(error, |error: &std::io::Error| {
        matches!(
            error.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
        )
    })
}

/// Whether `error`, or an error that caused it, is a `T` that `matches`.
pub fn is_caused_by<T: Error + 'static>(
    error: &(dyn Error + 'static),
    matches: impl Fn(&T) -> bool,
) -> bool {
    causes(error)
        .filter_map(|error| error.downcast_ref::<T>())
        .any(matches)
}

/// `error`, then each error that caused the one before it. The source of an
/// [`std::io::Error`] that wraps another error is that error's own source, so
/// the wrapped error is taken here instead.
fn causes<'a>(error: &'a (dyn Error + 'static)) -> impl Iterator<Item = &'a (dyn Error + 'static)> {
    std::iter::successors(Some(error), |&error| {
        match error
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            Some(wrapped) => Some(wrapped as &(dyn Error + 'static)),
            None => error.source(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::is_transient_object_store_failure;

    fn generic(source: impl std::error::Error + Send + Sync + 'static) -> object_store::Error {
        object_store::Error::Generic {
            store: "test",
            source: Box::new(source),
        }
    }

    /// The startup retry covers a store that cannot be reached, and nothing a
    /// retry cannot change: refused credentials, permissions, configuration or
    /// path, or a local directory the filesystem refuses to write, which a local
    /// store reports as `Generic`.
    #[test]
    fn only_an_unreachable_store_is_transient() {
        let io = |kind| std::io::Error::new(kind, "test");
        let cases: Vec<(&str, object_store::Error, bool)> = vec![
            (
                "connection refused",
                generic(io(std::io::ErrorKind::ConnectionRefused)),
                true,
            ),
            ("timed out", generic(io(std::io::ErrorKind::TimedOut)), true),
            (
                "local permission denied",
                generic(io(std::io::ErrorKind::PermissionDenied)),
                false,
            ),
            (
                "read-only filesystem",
                generic(io(std::io::ErrorKind::ReadOnlyFilesystem)),
                false,
            ),
            (
                "permission denied",
                object_store::Error::PermissionDenied {
                    path: "p".to_string(),
                    source: Box::new(io(std::io::ErrorKind::Other)),
                },
                false,
            ),
            (
                "unauthenticated",
                object_store::Error::Unauthenticated {
                    path: "p".to_string(),
                    source: Box::new(io(std::io::ErrorKind::Other)),
                },
                false,
            ),
            (
                "not found",
                object_store::Error::NotFound {
                    path: "p".to_string(),
                    source: Box::new(io(std::io::ErrorKind::NotFound)),
                },
                false,
            ),
        ];
        for (name, error, transient) in cases {
            // As the accelerator reports it: the store error is a source, not the error.
            let wrapped: Box<dyn std::error::Error + Send + Sync> =
                format!("Acceleration initialization failed: {error}").into();
            assert!(
                !is_transient_object_store_failure(wrapped.as_ref()),
                "a message alone carries no store error: {name}"
            );
            assert_eq!(
                is_transient_object_store_failure(&error),
                transient,
                "{name}"
            );
            // As a file upload reports it.
            assert_eq!(
                is_transient_object_store_failure(&std::io::Error::other(error)),
                transient,
                "{name}, wrapped in an I/O error"
            );
        }
    }
}
