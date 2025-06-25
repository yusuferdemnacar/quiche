// Copyright (C) 2020, Cloudflare, Inc.
// All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are
// met:
//
//     * Redistributions of source code must retain the above copyright notice,
//       this list of conditions and the following disclaimer.
//
//     * Redistributions in binary form must reproduce the above copyright
//       notice, this list of conditions and the following disclaimer in the
//       documentation and/or other materials provided with the distribution.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS
// IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
// THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR
// PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
// CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
// EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO,
// PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR
// PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
// LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING
// NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
// SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

use crate::Error;
use crate::Result;

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::collections::HashMap;
use std::time::Instant;

// Maximum range between lowest and highest key in cache. Used to purge old dgrams
// from the cache that have not been retransmitted.
const DGRAM_CACHE_RANGE: u64 = 2000;

#[derive(Clone)]
pub struct DatagramQueueElem {
    pub id: u64,
    pub data: Vec<u8>,
    pub flow: u64,
    pub queued_at: Instant,
}

impl DatagramQueueElem {
    fn new(id: u64, data: Vec<u8>, flow: u64) -> DatagramQueueElem {
        DatagramQueueElem { id, data, flow, queued_at: Instant::now() }
    }
}

/// Keeps track of DATAGRAM frames.
#[derive(Default)]
pub struct DatagramQueue {
    queue: Option<VecDeque<DatagramQueueElem>>,
    queue_max_len: usize,
    queue_bytes_size: usize,
    next_id: u64,
    // TODO: "expire" entries (purge fn) if datagram frames are lost (never ACKed)
    // force decision when the frame is marked as lost?
    cache: Option<BTreeMap<u64, DatagramQueueElem>>,
    pub flow_byte_sizes: Option<HashMap<u64, usize>>,
}

impl DatagramQueue {
    pub fn new(queue_max_len: usize) -> Self {
        DatagramQueue {
            queue: None,
            queue_bytes_size: 0,
            queue_max_len,
            next_id: 0,
            cache: None,
            flow_byte_sizes: None,
        }
    }

    pub fn iter(&mut self) -> impl Iterator<Item = &DatagramQueueElem> {
        self.queue
            .get_or_insert_with(Default::default)
            .iter()
    }

    pub fn flow_byte_sizes(&mut self) -> &HashMap<u64, usize> {
        self.flow_byte_sizes
            .get_or_insert_with(Default::default)
    }

    pub fn push(&mut self, data: Vec<u8>) -> Result<()> {
        self.push_to_flow(data, 0)
    }

    pub fn push_to_flow(&mut self, data: Vec<u8>, flow: u64) -> Result<()> {
        if self.is_full() {
            return Err(Error::Done);
        }

        self.queue_bytes_size += data.len();
        *self.flow_byte_sizes
            .get_or_insert_with(|| HashMap::new())
            .entry(flow)
            .or_default() += data.len();
        let elem = DatagramQueueElem::new(self.next_id, data, flow);
        self.queue
            .get_or_insert_with(Default::default)
            .push_back(elem);
        self.next_id += 1;

        Ok(())
    }

    pub fn peek_front_len(&self) -> Option<usize> {
        self.queue.as_ref().and_then(|q| q.front().map(|d| d.data.len()))
    }

    pub fn peek_front_bytes(&self, buf: &mut [u8], len: usize) -> Result<usize> {
        match self.queue.as_ref().and_then(|q| q.front()) {
            Some(d) => {
                let len = std::cmp::min(len, d.data.len());
                if buf.len() < len {
                    return Err(Error::BufferTooShort);
                }

                buf[..len].copy_from_slice(&d.data[..len]);
                Ok(len)
            },

            None => Err(Error::Done),
        }
    }

    pub fn pop(&mut self) -> Option<Vec<u8>> {
        self.pop_with_id().map(|d| d.data)
    }

    pub fn pop_with_id(&mut self) -> Option<DatagramQueueElem> {
        if let Some(d) = self.queue.as_mut().and_then(|q| q.pop_front()) {
            self.queue_bytes_size = self.queue_bytes_size.saturating_sub(d.data.len());
            let flow_byte_size = self.flow_byte_sizes
                .get_or_insert_with(|| HashMap::new())
                .entry(d.flow)
                .or_default().saturating_sub(d.data.len());
            self.flow_byte_sizes.as_mut().unwrap().insert(d.flow, flow_byte_size);

            let cache = self.cache.get_or_insert_with(Default::default);
            cache.insert(d.id, d.clone());
            
            while cache.keys().max().unwrap_or(&0) - cache.keys().min().unwrap_or(&0) > DGRAM_CACHE_RANGE {
                cache.pop_first();
            }

            return Some(d);
        }

        None
    }

    /// If the packet is waiting to be sent, it is poped from the send queue. Otherwise, a copy is returned from the cache.
    pub fn get_id(&mut self, id: u64) -> Option<DatagramQueueElem> {
        if id >= self.next_id - self.len() as u64 {
            match self.queue.as_ref()?.binary_search_by_key(&id, |e| e.id) {
                Ok(idx) => self.queue.as_mut()?.remove(idx),
                Err(_) => {
                    warn!("Did not find {id} in queue");
                    None
                },
            }
        } else {
            self.cache.as_ref()?.get_key_value(&id).map(|(_, v)| v.clone())
        }
    }

    // Return and remove the packet with `id` from the datagram cache
    pub fn pop_cache(&mut self, id: u64) -> Option<DatagramQueueElem> {
        self.cache.as_mut()?.remove(&id)
    }

    pub fn peek_id_len(&self, id: u64) -> Option<usize> {
        debug!("peek_id_len({id}): next_id={}, len={}", self.next_id, self.len());
        if id >= self.next_id {
            None
        } else if id >= self.next_id - self.len() as u64 {
            // 0 1 2 3 4 5
            // 3 4 5 6 7 8    len=6
            //             9
            //   4
            let idx = id - (self.next_id - self.len() as u64);
            let e = self.queue
                .as_ref()?
                .get(idx as usize);
            if let Some(e) = e {
                assert!(e.id == id);
                Some(e.data.len())
            } else {
                None
            }
            // self.queue
            //     .as_ref()?
            //     .get(index)
            //     .iter()
            //     .find(|e| e.id == id)
            //     .map(|e| e.data.len())
        } else {
            self.cache.as_ref()?.get(&id).map(|v| v.data.len())
        }
    }

    pub fn has_pending(&self) -> bool {
        !self.queue.as_ref().map(|q| q.is_empty()).unwrap_or(true)
    }

    pub fn purge<F: Fn(&[u8]) -> bool>(&mut self, f: F) {
        if let Some(q) = self.queue.as_mut() {
            q.retain(|d| !f(&d.data));
            self.queue_bytes_size = q.iter().fold(0, |total, d| total + d.data.len());
        }
    }

    pub fn is_full(&self) -> bool {
        self.len() == self.queue_max_len
    }

    pub fn len(&self) -> usize {
        self.queue.as_ref().map(|q| q.len()).unwrap_or(0)
    }

    pub fn byte_size(&self) -> usize {
        self.queue_bytes_size
    }
}
