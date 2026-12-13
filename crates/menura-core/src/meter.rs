//! Per-channel counters and JSON-lines diagnostics.

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChannelStats {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub rtt_samples: u32,
    pub rtt_micros: u32,
    pub resumes: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamStats {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub queue_depth: u32,
    pub priority: u8,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Meter {
    channels: Vec<ChannelStats>,
}

impl Meter {
    pub fn with_channels(count: usize) -> Self {
        Self {
            channels: vec![ChannelStats::default(); count],
        }
    }

    pub fn channels(&self) -> &[ChannelStats] {
        &self.channels
    }

    pub fn channel_mut(&mut self, id: u8) -> Option<&mut ChannelStats> {
        self.channels.get_mut(id as usize)
    }

    pub fn record_in(&mut self, channel: u8, bytes: usize) {
        if let Some(stats) = self.channel_mut(channel) {
            stats.bytes_in = stats.bytes_in.saturating_add(bytes as u64);
        }
    }

    pub fn record_out(&mut self, channel: u8, bytes: usize) {
        if let Some(stats) = self.channel_mut(channel) {
            stats.bytes_out = stats.bytes_out.saturating_add(bytes as u64);
        }
    }

    pub fn record_rtt(&mut self, channel: u8, micros: u32) {
        if let Some(stats) = self.channel_mut(channel) {
            stats.rtt_samples = stats.rtt_samples.saturating_add(1);
            stats.rtt_micros = micros;
        }
    }

    pub fn record_resume(&mut self, channel: u8) {
        if let Some(stats) = self.channel_mut(channel) {
            stats.resumes = stats.resumes.saturating_add(1);
        }
    }

    pub fn to_json_lines(&self) -> String {
        let mut out = String::new();
        for (id, stats) in self.channels.iter().enumerate() {
            out.push_str(&format!(
                "{{\"kind\":\"channel\",\"id\":{id},\"bytes_in\":{},\"bytes_out\":{},\"rtt_samples\":{},\"rtt_micros\":{},\"resumes\":{}}}\n",
                stats.bytes_in, stats.bytes_out, stats.rtt_samples, stats.rtt_micros, stats.resumes
            ));
        }
        out
    }
}
