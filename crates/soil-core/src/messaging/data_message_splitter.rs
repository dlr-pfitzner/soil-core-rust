use std::collections::BTreeMap;

use thiserror::Error;

use crate::encoding::{EncodeError, MessageEncoding};
use crate::{Message, Path, Sample, SampleTree, Timestamp};

#[derive(Debug, Error)]
pub enum ResponseSplitError {
    #[error(transparent)]
    Encode(#[from] EncodeError),
    #[error("a response chunk payload of {actual} bytes exceeds the maximum {maximum}")]
    PayloadTooLarge { actual: usize, maximum: usize },
    #[error("response contains too many messages")]
    TooManyMessages,
}

#[derive(Debug)]
pub(crate) struct ResponsePlan<'a> {
    id: Option<i64>,
    time: Option<Timestamp>,
    count: u64,
    pub chunks: Vec<ResponseChunk<'a>>,
}

#[derive(Debug)]
pub(crate) struct ResponseChunk<'a> {
    path: Path,
    samples: &'a [Sample],
}

impl ResponsePlan<'_> {
    pub fn message(&self, chunk: &ResponseChunk<'_>) -> Message {
        chunk_message(&chunk.path, chunk.samples, self.id, self.time, self.count)
    }
}

pub(crate) fn plan_response<'a, E>(
    message: &'a Message,
    encoding: &E,
    max_payload_length: usize,
) -> Result<ResponsePlan<'a>, ResponseSplitError>
where
    E: MessageEncoding + ?Sized,
{
    let mut chunks = Vec::new();
    plan_node(
        &message.data,
        &message.path,
        message.id,
        message.time,
        encoding,
        max_payload_length,
        &mut chunks,
    )?;
    let count = u64::try_from(chunks.len()).map_err(|_| ResponseSplitError::TooManyMessages)?;
    Ok(ResponsePlan {
        id: message.id,
        time: message.time,
        count,
        chunks,
    })
}

fn plan_node<'a, E>(
    tree: &'a SampleTree,
    path: &Path,
    id: Option<i64>,
    time: Option<Timestamp>,
    encoding: &E,
    max_payload_length: usize,
    chunks: &mut Vec<ResponseChunk<'a>>,
) -> Result<(), ResponseSplitError>
where
    E: MessageEncoding + ?Sized,
{
    if tree.samples.is_empty() {
        if tree.children.is_empty() {
            let chunk = ResponseChunk {
                path: path.clone(),
                samples: &[],
            };
            let actual = encoded_len(&chunk, id, time, encoding)?;
            if actual > max_payload_length {
                return Err(ResponseSplitError::PayloadTooLarge {
                    actual,
                    maximum: max_payload_length,
                });
            }
            chunks.push(chunk);
        }
    } else {
        plan_samples(tree, path, id, time, encoding, max_payload_length, chunks)?;
    }

    for (name, child) in &tree.children {
        let mut child_path = path.clone();
        child_path.push(name);
        plan_node(
            child,
            &child_path,
            id,
            time,
            encoding,
            max_payload_length,
            chunks,
        )?;
    }
    Ok(())
}

fn plan_samples<'a, E>(
    tree: &'a SampleTree,
    path: &Path,
    id: Option<i64>,
    time: Option<Timestamp>,
    encoding: &E,
    max_payload_length: usize,
    chunks: &mut Vec<ResponseChunk<'a>>,
) -> Result<(), ResponseSplitError>
where
    E: MessageEncoding + ?Sized,
{
    let mut start = 0;
    while start < tree.samples.len() {
        let single_end = start + 1;
        let single = ResponseChunk {
            path: path.clone(),
            samples: &tree.samples[start..single_end],
        };
        let actual = encoded_len(&single, id, time, encoding)?;
        if actual > max_payload_length {
            return Err(ResponseSplitError::PayloadTooLarge {
                actual,
                maximum: max_payload_length,
            });
        }

        let mut best = single_end;
        let mut low = single_end + 1;
        let mut high = tree.samples.len();
        while low <= high {
            let middle = low + (high - low) / 2;
            let candidate = ResponseChunk {
                path: path.clone(),
                samples: &tree.samples[start..middle],
            };
            let actual = encoded_len(&candidate, id, time, encoding)?;
            if actual <= max_payload_length {
                best = middle;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        chunks.push(ResponseChunk {
            path: path.clone(),
            samples: &tree.samples[start..best],
        });
        start = best;
    }
    Ok(())
}

fn encoded_len<E>(
    chunk: &ResponseChunk<'_>,
    id: Option<i64>,
    time: Option<Timestamp>,
    encoding: &E,
) -> Result<usize, ResponseSplitError>
where
    E: MessageEncoding + ?Sized,
{
    let message = chunk_message(&chunk.path, chunk.samples, id, time, u64::MAX);
    Ok(encoding.encode(&message)?.len())
}

fn chunk_message(
    path: &Path,
    samples: &[Sample],
    id: Option<i64>,
    time: Option<Timestamp>,
    count: u64,
) -> Message {
    let mut message = Message::data(
        path.clone(),
        SampleTree {
            samples: samples.to_vec(),
            children: BTreeMap::new(),
        },
    );
    message.id = id;
    message.count = Some(count);
    message.time = time;
    message
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{ResponseSplitError, plan_response};
    use crate::encoding::{BinaryEncoding, MessageEncoding};
    use crate::{Message, Path, Sample, SampleTree, Timestamp, Value};

    fn sample(index: i64) -> Sample {
        Sample::new(
            Value::Integer(index),
            Some(Timestamp::from_unix_micros(1_700_000_000_000_000 + index)),
        )
    }

    #[test]
    fn plans_standard_messages_within_the_payload_limit() {
        let encoding = BinaryEncoding::default();
        let mut tree = SampleTree::new((0..100).map(sample).collect(), BTreeMap::new());
        tree.children
            .insert("empty".to_owned(), SampleTree::empty());
        tree.children.insert(
            "child".to_owned(),
            SampleTree::new((100..200).map(sample).collect(), BTreeMap::new()),
        );
        let mut message = Message::data(Path::from(["device"]), tree);
        message.id = Some(42);
        message.count = Some(1);
        assert!(encoding.encode(&message).unwrap().len() > 256);

        let plan = plan_response(&message, &encoding, 256).unwrap();
        assert!(plan.chunks.len() > 2);
        assert!(plan.chunks.iter().any(|chunk| {
            chunk.path == Path::from(["device", "empty"]) && chunk.samples.is_empty()
        }));
        let mut received = SampleTree::empty();
        for chunk in &plan.chunks {
            let outgoing = plan.message(chunk);
            assert_eq!(outgoing.id, Some(42));
            assert_eq!(outgoing.count, Some(plan.count));
            assert!(outgoing.data.children.is_empty());
            assert!(encoding.encode(&outgoing).unwrap().len() <= 256);
            received.merge_at_path(&outgoing.data, &outgoing.path);
        }
        assert_eq!(received.total_samples(), 200);
        assert!(
            received
                .existing_node(&Path::from(["device", "empty"]))
                .is_some()
        );
    }

    #[test]
    fn benchmark_chunks_match_the_cross_language_runner() {
        let encoding = BinaryEncoding::default();
        let samples = (0..6000)
            .rev()
            .map(|index| {
                Sample::new(
                    Value::Integer(index),
                    Some(Timestamp::from_unix_seconds(1_700_000_000.0 + index as f64).unwrap()),
                )
            })
            .collect();
        let mut message = Message::data(
            Path::from(["large"]),
            SampleTree {
                samples,
                children: BTreeMap::new(),
            },
        );
        message.id = Some(1);
        message.count = Some(1);
        let plan = plan_response(&message, &encoding, 65_535).unwrap();
        let lengths = plan
            .chunks
            .iter()
            .map(|chunk| chunk.samples.len())
            .collect::<Vec<_>>();
        assert_eq!(lengths, vec![5957, 43]);
    }

    #[test]
    fn rejects_a_single_sample_that_cannot_fit() {
        let encoding = BinaryEncoding::default();
        let mut message = Message::data(
            Path::from(["device"]),
            SampleTree::of_value(Value::Integer(1), Some(Timestamp::from_unix_micros(1))),
        );
        message.id = Some(1);
        let error = plan_response(&message, &encoding, 1).unwrap_err();
        assert!(matches!(
            error,
            ResponseSplitError::PayloadTooLarge { maximum: 1, .. }
        ));
    }

    fn assert_valid_plan(message: &Message, maximum: usize) -> Vec<usize> {
        let encoding = BinaryEncoding::default();
        let plan = plan_response(message, &encoding, maximum).unwrap();
        let mut total = 0;
        for chunk in &plan.chunks {
            let outgoing = plan.message(chunk);
            assert!(encoding.encode(&outgoing).unwrap().len() <= maximum);
            total += chunk.samples.len();
        }
        assert_eq!(total, message.data.total_samples());
        plan.chunks
            .iter()
            .map(|chunk| chunk.samples.len())
            .collect()
    }

    #[test]
    fn sample_count_and_varint_boundaries_are_lossless() {
        for count in [1, 14, 15, 16, 127, 128, 129, 1000] {
            let samples = (0..count)
                .map(|index| {
                    if index % 2 == 0 {
                        sample(index)
                    } else {
                        Sample::new(
                            Value::String("x".repeat((index % 17 + 1) as usize)),
                            sample(index).timestamp,
                        )
                    }
                })
                .collect();
            let message = Message::data(
                Path::from(["device"]),
                SampleTree::new(samples, BTreeMap::new()),
            );
            let lengths = assert_valid_plan(&message, 256);
            assert!(!lengths.is_empty(), "count {count}");
            assert_eq!(lengths.iter().sum::<usize>(), count as usize);
        }
    }

    #[test]
    fn variable_width_values_and_empty_trees_are_lossless() {
        let samples = [100, 200, 400]
            .into_iter()
            .enumerate()
            .map(|(index, length)| {
                Sample::new(
                    Value::String("x".repeat(length)),
                    Some(Timestamp::from_unix_micros(index as i64)),
                )
            })
            .collect();
        let message = Message::data(
            Path::from(["device"]),
            SampleTree::new(samples, BTreeMap::new()),
        );
        let lengths = assert_valid_plan(&message, 512);
        assert!(lengths.len() > 1);

        let empty = Message::data(Path::from(["empty"]), SampleTree::empty());
        assert_eq!(assert_valid_plan(&empty, 64), vec![0]);
    }
}
