//! x0phi's attention meter.

use std::time::Instant;

#[derive(Debug, Clone)]
pub struct AttentionMeter {
    pub value: f32,
    pub decay_rate: f32,
    last_tick: Instant,
    chat_diminish: u32,
}

impl Default for AttentionMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl AttentionMeter {
    pub fn new() -> Self {
        Self {
            value: 100.0,
            decay_rate: 2.0,
            last_tick: Instant::now(),
            chat_diminish: 0,
        }
    }

    pub fn with_value(value: f32) -> Self {
        Self {
            value: value.clamp(0.0, 100.0),
            ..Self::new()
        }
    }

    pub fn tick(&mut self) {
        let elapsed = self.last_tick.elapsed().as_secs_f32();
        self.last_tick = Instant::now();
        self.value = (self.value - self.decay_rate * elapsed).clamp(0.0, 100.0);
    }

    pub fn chat_boost(&mut self) {
        let boost = 12.0 - 2.0 * self.chat_diminish as f32;
        self.value = (self.value + boost.max(1.0)).clamp(0.0, 100.0);
        self.chat_diminish = self.chat_diminish.saturating_add(1);
    }

    pub fn feed_boost(&mut self) {
        self.value = (self.value + 25.0).clamp(0.0, 100.0);
        self.chat_diminish = 0;
    }
    pub fn lure_drain(&mut self) {
        self.value = (self.value - 15.0).clamp(0.0, 100.0);
    }

    pub fn is_bored(&self) -> bool {
        self.value <= 0.0
    }

    pub fn percent(&self) -> u8 {
        self.value.round().clamp(0.0, 100.0) as u8
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn decays_and_clamps() {
        let mut meter = AttentionMeter::with_value(5.0);
        meter.decay_rate = 2.0;
        meter.last_tick = Instant::now() - Duration::from_secs(10);
        meter.tick();
        assert_eq!(meter.value, 0.0);
        assert!(meter.is_bored());
    }

    #[test]
    fn chat_diminishing_returns() {
        let mut meter = AttentionMeter::with_value(0.0);
        meter.chat_boost();
        assert_eq!(meter.value, 12.0);
        meter.chat_boost();
        assert_eq!(meter.value, 22.0); // +10
        meter.chat_boost();
        assert_eq!(meter.value, 30.0); // +8
        for _ in 0..20 {
            meter.chat_boost();
        }
        assert!(meter.value <= 100.0);
    }

    #[test]
    fn feed_boost_resets_diminish() {
        let mut meter = AttentionMeter::with_value(10.0);
        meter.chat_boost();
        meter.chat_boost();
        meter.feed_boost();
        assert_eq!(meter.value, 57.0);
        meter.value = 0.0;
        meter.chat_boost();
        assert_eq!(meter.value, 12.0);
    }

    #[test]
    fn lure_drain_subtracts() {
        let mut meter = AttentionMeter::with_value(50.0);
        meter.lure_drain();
        assert_eq!(meter.value, 35.0);
        meter.lure_drain();
        assert_eq!(meter.value, 20.0);
        meter.lure_drain();
        assert_eq!(meter.value, 5.0);
        meter.lure_drain();
        assert_eq!(meter.value, 0.0); // clamped
        assert!(meter.is_bored());
    }
}
