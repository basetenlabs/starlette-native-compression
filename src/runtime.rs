use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::{generic, TaskLocals};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::{JoinError, JoinHandle};

struct RuntimeState {
    runtime: Mutex<Option<Runtime>>,
    handle: Handle,
}

static RUNTIME: OnceLock<RuntimeState> = OnceLock::new();

// Set the owner before entering OnceLock, including during first-use initialization.
static OWNER_PID: AtomicU32 = AtomicU32::new(0);
static CLOSED: AtomicBool = AtomicBool::new(false);

fn runtime_handle() -> &'static Handle {
    if OWNER_PID.load(Ordering::Acquire) == 0 {
        OWNER_PID.store(std::process::id(), Ordering::Release);
    }
    &RUNTIME
        .get_or_init(|| {
            let runtime = Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(crate::codec_worker_count())
                .build()
                .expect("could not start the codec runtime");
            RuntimeState {
                handle: runtime.handle().clone(),
                runtime: Mutex::new(Some(runtime)),
            }
        })
        .handle
}

struct CodecRuntime;

impl generic::Runtime for CodecRuntime {
    type JoinError = JoinError;
    type JoinHandle = JoinHandle<()>;

    fn spawn<F: Future<Output = ()> + Send + 'static>(future: F) -> Self::JoinHandle {
        runtime_handle().spawn(future)
    }

    fn spawn_blocking<F: FnOnce() + Send + 'static>(work: F) -> Self::JoinHandle {
        runtime_handle().spawn_blocking(work)
    }
}

tokio::task_local! {
    static TASK_LOCALS: TaskLocals;
}

impl generic::ContextExt for CodecRuntime {
    fn scope<F, T>(locals: TaskLocals, future: F) -> Pin<Box<dyn Future<Output = T> + Send>>
    where
        F: Future<Output = T> + Send + 'static,
    {
        Box::pin(TASK_LOCALS.scope(locals, future))
    }

    fn get_task_locals() -> Option<TaskLocals> {
        TASK_LOCALS.try_with(Clone::clone).ok()
    }
}

fn check_access(owner: u32, current: u32, closed: bool) -> Result<(), &'static str> {
    if owner != 0 && owner != current {
        return Err("codec runtime belongs to the parent process; initialize codecs after fork");
    }
    if closed {
        return Err("codec runtime has been shut down");
    }
    Ok(())
}

pub(crate) fn future_into_py<F, T>(py: Python<'_>, future: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    check_access(
        OWNER_PID.load(Ordering::Acquire),
        std::process::id(),
        CLOSED.load(Ordering::Acquire),
    )
    .map_err(PyRuntimeError::new_err)?;
    generic::future_into_py::<CodecRuntime, _, _>(py, future)
}

#[pyfunction]
fn shutdown(py: Python<'_>) {
    CLOSED.store(true, Ordering::Release);
    if OWNER_PID.load(Ordering::Acquire) != std::process::id() {
        return;
    }
    if let Some(state) = RUNTIME.get() {
        let runtime = state.runtime.lock().unwrap().take();
        // Finish blocking tasks before Python finalizes. Completion callbacks
        // can still need the GIL while the runtime shuts down.
        py.detach(move || drop(runtime));
    }
}

pub(crate) fn register_shutdown(py: Python<'_>) -> PyResult<()> {
    py.import("atexit")?
        .call_method1("register", (wrap_pyfunction!(shutdown, py)?,))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check_access;

    #[test]
    fn runtime_lifecycle() {
        assert!(check_access(0, 2, false).is_ok());
        assert!(check_access(2, 2, false).is_ok());
        assert!(check_access(1, 2, false).is_err());
        assert!(check_access(0, 2, true).is_err());
        assert!(check_access(2, 2, true).is_err());
    }
}
