use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};

use pyo3::prelude::*;
use pyo3_async_runtimes::{generic, TaskLocals};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::{JoinError, JoinHandle};

struct RuntimeState {
    runtime: Mutex<Option<Runtime>>,
    handle: Handle,
    pid: u32,
}

static RUNTIME: OnceLock<RuntimeState> = OnceLock::new();

fn runtime_handle() -> &'static Handle {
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
                pid: std::process::id(),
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

pub(crate) fn future_into_py<F, T>(py: Python<'_>, future: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    generic::future_into_py::<CodecRuntime, _, _>(py, future)
}

#[pyfunction]
fn shutdown(py: Python<'_>) {
    if let Some(state) = RUNTIME
        .get()
        .filter(|state| state.pid == std::process::id())
    {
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
