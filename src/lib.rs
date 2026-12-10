use std::io::{self, Read, Write};
use std::sync::{Arc, OnceLock};

use brotli::reader::StandardAlloc;
use brotli::BrotliResult;
use flate2::{read::MultiGzDecoder, write::GzEncoder, Compression};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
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

    fn encode(self, mut input: &[u8], zstd_level: i32) -> io::Result<Vec<u8>> {
        match self {
            Self::Gzip => {
                let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
                writer.write_all(input)?;
                writer.finish()
            }
            Self::Zstd => zstd::bulk::compress(input, zstd_level),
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
                let mut decoder = zstd::stream::read::Decoder::with_buffer(input)?;
                // Cap the decoder's window before it allocates memory for the frame.
                let window_log = limit
                    .clamp(8 * 1024 * 1024, 128 * 1024 * 1024)
                    .next_power_of_two()
                    .trailing_zeros();
                decoder.window_log_max(window_log)?;
                read_limited(decoder, &mut output, limit)?;
            }
            Self::Brotli => decode_brotli(input, &mut output, limit)?,
        }
        Ok(output)
    }
}

fn decode_brotli(input: &[u8], output: &mut Vec<u8>, limit: usize) -> Result<(), DecodeFailure> {
    // The strict state rejects the non-standard large-window extension, which
    // keeps the window and the decoder's ring buffer within the RFC 7932 limits.
    let mut state = brotli::BrotliState::new_strict(
        StandardAlloc::default(),
        StandardAlloc::default(),
        StandardAlloc::default(),
    );
    let mut available_in = input.len();
    let mut input_offset = 0;
    let mut total_out = 0;
    let mut buffer = [0; 32 * 1024];
    loop {
        let mut available_out = buffer.len().min((limit - output.len()).saturating_add(1));
        let mut output_offset = 0;
        let result = brotli::BrotliDecompressStream(
            &mut available_in,
            &mut input_offset,
            input,
            &mut available_out,
            &mut output_offset,
            &mut buffer,
            &mut total_out,
            &mut state,
        );
        if output_offset > limit - output.len() {
            return Err(DecodeFailure::LimitExceeded);
        }
        output.extend_from_slice(&buffer[..output_offset]);
        match result {
            BrotliResult::NeedsMoreOutput => {}
            // The whole input is already available, so waiting for more means truncation.
            BrotliResult::NeedsMoreInput => {
                return Err(DecodeFailure::Invalid(invalid_data(
                    "truncated brotli stream",
                )));
            }
            BrotliResult::ResultFailure => {
                return Err(DecodeFailure::Invalid(invalid_data(
                    "invalid brotli stream",
                )));
            }
            // Exactly one stream is accepted; bytes after its end are not part of it.
            BrotliResult::ResultSuccess if input_offset == input.len() => return Ok(()),
            BrotliResult::ResultSuccess => {
                return Err(DecodeFailure::Invalid(invalid_data(
                    "trailing data after brotli stream",
                )));
            }
        }
    }
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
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

#[pyfunction(signature = (input, encoding, zstd_level=3))]
fn compress<'py>(
    py: Python<'py>,
    input: Bound<'py, PyBytes>,
    encoding: &str,
    zstd_level: i32,
) -> PyResult<Bound<'py, PyAny>> {
    let encoding = Encoding::parse(encoding)?;
    let input = PyBackedBytes::from(input);
    future_into_py(py, async move {
        // The bridge converts the Vec into Python bytes while delivering the result.
        run_codec(codec_slots(), move || encoding.encode(&input, zstd_level))
            .await?
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))
    })
}

#[pyfunction]
fn decompress<'py>(
    py: Python<'py>,
    input: Bound<'py, PyBytes>,
    encoding: &str,
    limit: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let encoding = Encoding::parse(encoding)?;
    if input.as_bytes().is_empty() {
        return Err(DecodeError::new_err("empty encoded body"));
    }
    let input = PyBackedBytes::from(input);
    future_into_py(py, async move {
        run_codec(codec_slots(), move || encoding.decode(&input, limit))
            .await?
            .map_err(|error| match error {
                DecodeFailure::Invalid(error) => DecodeError::new_err(error.to_string()),
                DecodeFailure::LimitExceeded => {
                    OutputLimitExceeded::new_err("decoded body exceeds limit")
                }
            })
    })
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    runtime::register_shutdown(module.py())?;

    module.add(
        "ZSTD_LEVEL_BOUNDS",
        zstd::compression_level_range().into_inner(),
    )?;
    module.add("DecodeError", module.py().get_type::<DecodeError>())?;
    module.add(
        "OutputLimitExceeded",
        module.py().get_type::<OutputLimitExceeded>(),
    )?;
    module.add_function(wrap_pyfunction!(compress, module)?)?;
    module.add_function(wrap_pyfunction!(decompress, module)?)?;
    Ok(())
}
