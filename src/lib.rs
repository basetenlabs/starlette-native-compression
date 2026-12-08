use std::io::{self, Read, Write};
use std::sync::{Arc, OnceLock};

use flate2::{read::MultiGzDecoder, write::GzEncoder, Compression};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::sync::Semaphore;

mod runtime;
#[cfg(test)]
mod tests;

use runtime::future_into_py;

create_exception!(_native, DecodeError, PyValueError);
create_exception!(_native, OutputLimitExceeded, PyValueError);

static CODEC_SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();

fn codec_worker_count() -> usize {
    std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8)
}

fn codec_slots() -> &'static Arc<Semaphore> {
    CODEC_SLOTS.get_or_init(|| Arc::new(Semaphore::new(codec_worker_count())))
}

async fn run_codec<T, F>(slots: &Arc<Semaphore>, codec: F) -> PyResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let permit = Arc::clone(slots)
        .acquire_owned()
        .await
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    tokio::task::spawn_blocking(move || {
        // The worker keeps its slot even if the caller stops awaiting it.
        let _permit = permit;
        codec()
    })
    .await
    .map_err(|error| PyRuntimeError::new_err(error.to_string()))
}

#[derive(Clone, Copy)]
enum Encoding {
    Gzip,
    Zstd,
    Brotli,
}

impl Encoding {
    fn parse(name: &str) -> PyResult<Self> {
        match name {
            "gzip" => Ok(Self::Gzip),
            "zstd" => Ok(Self::Zstd),
            "br" => Ok(Self::Brotli),
            _ => Err(PyValueError::new_err("unsupported content encoding")),
        }
    }

    fn encode(self, mut input: &[u8]) -> io::Result<Vec<u8>> {
        match self {
            Self::Gzip => {
                let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
                writer.write_all(input)?;
                writer.finish()
            }
            Self::Zstd => zstd::stream::encode_all(input, 3),
            Self::Brotli => {
                let mut output = Vec::new();
                brotli::BrotliCompress(
                    &mut input,
                    &mut output,
                    &brotli::enc::BrotliEncoderParams {
                        quality: 4,
                        ..Default::default()
                    },
                )?;
                Ok(output)
            }
        }
    }

    fn decode(self, input: &[u8], limit: usize) -> Result<Vec<u8>, DecodeFailure> {
        let mut output = Vec::new();
        match self {
            Self::Gzip => read_limited(MultiGzDecoder::new(input), &mut output, limit)?,
            Self::Zstd => {
                let mut decoder = zstd::stream::read::Decoder::new(input)?;
                // Cap the decoder's window before it allocates memory for the frame.
                let window_log = limit
                    .clamp(8 * 1024 * 1024, 128 * 1024 * 1024)
                    .next_power_of_two()
                    .trailing_zeros();
                decoder.window_log_max(window_log)?;
                read_limited(decoder, &mut output, limit)?;
            }
            Self::Brotli => {
                read_limited(brotli::Decompressor::new(input, 4096), &mut output, limit)?;
            }
        }
        Ok(output)
    }
}

enum DecodeFailure {
    Invalid(io::Error),
    LimitExceeded,
}

impl From<io::Error> for DecodeFailure {
    fn from(error: io::Error) -> Self {
        Self::Invalid(error)
    }
}

fn read_limited(
    reader: impl Read,
    output: &mut Vec<u8>,
    limit: usize,
) -> Result<(), DecodeFailure> {
    reader
        .take((limit as u64).saturating_add(1))
        .read_to_end(output)?;
    if output.len() > limit {
        return Err(DecodeFailure::LimitExceeded);
    }
    Ok(())
}

#[pyfunction]
fn compress<'py>(
    py: Python<'py>,
    input: Py<PyBytes>,
    encoding: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let encoding = Encoding::parse(encoding)?;
    future_into_py(py, async move {
        let result = run_codec(codec_slots(), move || {
            let bytes = Python::attach(|py| input.as_bytes(py));
            encoding.encode(bytes)
        })
        .await?
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        Ok(Python::attach(|py| PyBytes::new(py, &result).unbind()))
    })
}

#[pyfunction]
fn decompress<'py>(
    py: Python<'py>,
    input: Py<PyBytes>,
    encoding: &str,
    limit: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let encoding = Encoding::parse(encoding)?;
    if input.as_bytes(py).is_empty() {
        return Err(DecodeError::new_err("empty encoded body"));
    }
    future_into_py(py, async move {
        let result = run_codec(codec_slots(), move || {
            let bytes = Python::attach(|py| input.as_bytes(py));
            encoding.decode(bytes, limit)
        })
        .await?
        .map_err(|error| match error {
            DecodeFailure::Invalid(error) => DecodeError::new_err(error.to_string()),
            DecodeFailure::LimitExceeded => {
                OutputLimitExceeded::new_err("decoded body exceeds limit")
            }
        })?;
        Ok(Python::attach(|py| PyBytes::new(py, &result).unbind()))
    })
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    runtime::register_shutdown(module.py())?;

    module.add("DecodeError", module.py().get_type::<DecodeError>())?;
    module.add(
        "OutputLimitExceeded",
        module.py().get_type::<OutputLimitExceeded>(),
    )?;
    module.add_function(wrap_pyfunction!(compress, module)?)?;
    module.add_function(wrap_pyfunction!(decompress, module)?)?;
    Ok(())
}
