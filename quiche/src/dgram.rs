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

use itertools::Itertools;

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
    /// Whether the peer has acknowledged this datagram, which only a sent copy in the cache can be.
    pub acked: bool,
}

impl DatagramQueueElem {
    fn new(id: u64, data: Vec<u8>, flow: u64) -> DatagramQueueElem {
        DatagramQueueElem {
            id,
            data,
            flow,
            queued_at: Instant::now(),
            acked: false,
        }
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

    pub fn iter(&self) -> impl Iterator<Item = &DatagramQueueElem> {
        self.queue.iter().flatten()
    }

    /// Iterates in id order over the datagrams from `id` on, waiting or with a copy in the cache.
    pub fn held_from(&self, id: u64) -> impl Iterator<Item = &DatagramQueueElem> {
        let start = self
            .queue
            .as_ref()
            .map_or(0, |q| q.partition_point(|d| d.id < id));
        let waiting = self.queue.iter().flat_map(move |q| q.range(start..));
        let copies = self
            .cache
            .iter()
            .flat_map(move |c| c.range(id..).map(|(_, d)| d));
        copies.merge_by(waiting, |a, b| a.id < b.id)
    }

    pub fn next_id(&self) -> u64 {
        self.next_id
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
        self.remove_at(0)
    }

    /// If the packet is waiting to be sent, it is poped from the send queue. Otherwise, a copy is returned from the cache.
    pub fn get_id(&mut self, id: u64) -> Option<DatagramQueueElem> {
        match self.position(id) {
            Some(idx) => self.remove_at(idx),
            None => self.cache.as_ref()?.get(&id).cloned(),
        }
    }

    // Return and remove the packet with `id` from the datagram cache
    pub fn pop_cache(&mut self, id: u64) -> Option<DatagramQueueElem> {
        self.cache.as_mut()?.remove(&id)
    }

    /// Marks the cached copy of datagram `id` as acknowledged by the peer.
    pub fn mark_acked(&mut self, id: u64) {
        if let Some(d) = self.cache.as_mut().and_then(|c| c.get_mut(&id)) {
            d.acked = true;
        }
    }

    /// Drops the acknowledged copies below `id`, or all of them if `id` is `None`.
    pub fn drop_acked_below(&mut self, id: Option<u64>) {
        if let Some(cache) = self.cache.as_mut() {
            cache.retain(|&k, d| !d.acked || id.map_or(false, |id| k >= id));
        }
    }

    pub fn has_pending(&self) -> bool {
        !self.queue.as_ref().map(|q| q.is_empty()).unwrap_or(true)
    }

    pub fn purge<F: Fn(&[u8]) -> bool>(&mut self, f: F) {
        if let Some(q) = self.queue.as_mut() {
            q.retain(|d| !f(&d.data));
            self.queue_bytes_size = q.iter().fold(0, |total, d| total + d.data.len());

            let mut flow_byte_sizes = HashMap::new();
            for d in q.iter() {
                *flow_byte_sizes.entry(d.flow).or_default() += d.data.len();
            }
            self.flow_byte_sizes = Some(flow_byte_sizes);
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

    /// Takes the datagram at `idx` out of the queue and keeps a copy in the cache.
    fn remove_at(&mut self, idx: usize) -> Option<DatagramQueueElem> {
        let d = self.queue.as_mut()?.remove(idx)?;
        self.queue_bytes_size =
            self.queue_bytes_size.saturating_sub(d.data.len());
        self.sub_flow_bytes(d.flow, d.data.len());

        let cache = self.cache.get_or_insert_with(Default::default);
        cache.insert(d.id, d.clone());
        while let (Some((&oldest, _)), Some((&newest, _))) =
            (cache.first_key_value(), cache.last_key_value())
        {
            if newest - oldest <= DGRAM_CACHE_RANGE {
                break;
            }
            cache.pop_first();
        }

        Some(d)
    }

    fn position(&self, id: u64) -> Option<usize> {
        self.queue
            .as_ref()?
            .binary_search_by_key(&id, |d| d.id)
            .ok()
    }

    fn sub_flow_bytes(&mut self, flow: u64, len: usize) {
        let sizes = self.flow_byte_sizes.get_or_insert_with(HashMap::new);
        if let Some(size) = sizes.get_mut(&flow) {
            *size = size.saturating_sub(len);
            if *size == 0 {
                sizes.remove(&flow);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_flows(flows: &[u64]) -> DatagramQueue {
        let mut queue = DatagramQueue::new(10);
        for (i, flow) in flows.iter().enumerate() {
            queue.push_to_flow(vec![i as u8; 10], *flow).unwrap();
        }
        queue
    }

    #[test]
    fn take_by_id_out_of_order() {
        let mut queue = with_flows(&[0, 1, 0, 1]);

        assert_eq!(queue.get_id(2).map(|d| d.id), Some(2));
        let held: Vec<u64> = queue.held_from(0).map(|d| d.id).collect();
        assert_eq!(held, [0, 1, 2, 3]);
        assert_eq!(queue.byte_size(), 30);
        assert_eq!(queue.flow_byte_sizes().get(&0), Some(&10));

        assert_eq!(queue.pop_with_id().map(|d| d.id), Some(0));
        assert_eq!(queue.get_id(3).map(|d| d.id), Some(3));
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn take_by_id_keeps_copy() {
        let mut queue = with_flows(&[0]);

        assert_eq!(queue.get_id(0).map(|d| d.id), Some(0));
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.get_id(0).map(|d| d.id), Some(0));

        queue.pop_cache(0);
        assert!(queue.get_id(0).is_none());
    }

    #[test]
    fn purge_updates_flow_bytes() {
        let mut queue = with_flows(&[0, 1, 0]);

        queue.purge(|d| d[0] == 1);
        assert_eq!(queue.byte_size(), 20);
        assert_eq!(queue.flow_byte_sizes().get(&0), Some(&20));
        assert_eq!(queue.flow_byte_sizes().get(&1), None);
    }
}
