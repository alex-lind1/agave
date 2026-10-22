use {
    crate::{event::VotorEvent, timer_manager::stats::TimerManagerStats},
    solana_clock::Slot,
    solana_leader_schedule::NUM_CONSECUTIVE_LEADER_SLOTS,
    solana_runtime::leader_schedule_utils::last_of_consecutive_leader_slots,
    std::{
        cmp::Reverse,
        collections::{BinaryHeap, HashMap},
        ops::RangeInclusive,
        time::{Duration, Instant},
    },
};

/// Dynamic skip timeouts can be increased to a maximum of 1hour.
const MAX_TIMEOUT: Duration = Duration::from_secs(3600);

/// Calculate the timeout multiplier based on standstill state.
/// Returns 1.0 if not in standstill, or 1.05^n where n is the number of
/// leader windows since standstill started.
fn calculate_timeout_multiplier(slot: Slot, standstill_slot: Option<Slot>) -> f64 {
    match standstill_slot {
        None => 1.0,
        Some(standstill_slot) => {
            // Calculate number of leader windows since standstill
            let slots_since_standstill = slot.saturating_sub(standstill_slot);
            let leader_windows = slots_since_standstill
                .checked_div(NUM_CONSECUTIVE_LEADER_SLOTS.get() as Slot)
                .expect("NUM_CONSECUTIVE_LEADER_SLOTS is non-zero");
            // Extend timeout by 5% for each leader window
            1.05_f64.powi(leader_windows as i32)
        }
    }
}

struct TimeoutConfig {
    delta_timeout: Duration,
    delta_first_block: Duration,
    delta_block: Duration,
}

impl TimeoutConfig {
    fn scaled(&self, slot: Slot, standstill_slot: Option<Slot>) -> TimeoutConfig {
        let multiplier = calculate_timeout_multiplier(slot, standstill_slot);
        let delta_timeout = Duration::try_from_secs_f64(
            (self.delta_timeout.as_secs_f64() * multiplier).clamp(0.0, MAX_TIMEOUT.as_secs_f64()),
        )
        .unwrap_or(MAX_TIMEOUT);
        TimeoutConfig {
            delta_timeout,
            delta_first_block: self.delta_first_block,
            delta_block: self.delta_block,
        }
    }
}

/// Tracks the deadlines for the remaining slots in a leader window.
struct TimerState {
    slots: RangeInclusive<Slot>,
    deadline: Instant,
    delta_block: Duration,
    crashed_leader_check_pending: bool,
}

impl TimerState {
    fn new(slot: Slot, timeout_config: TimeoutConfig, now: Instant) -> (Self, Instant) {
        // Allow one first-slot budget plus network delay for the first FEC set.
        let deadline = now
            .checked_add(timeout_config.delta_timeout)
            .unwrap()
            .checked_add(timeout_config.delta_first_block)
            .unwrap();
        (
            Self {
                slots: slot..=last_of_consecutive_leader_slots(slot),
                deadline,
                delta_block: timeout_config.delta_block,
                crashed_leader_check_pending: true,
            },
            deadline,
        )
    }

    fn progress(&mut self, now: Instant) -> Option<VotorEvent> {
        if now < self.deadline {
            return None;
        }
        if self.crashed_leader_check_pending {
            self.crashed_leader_check_pending = false;
            // The same slot's block timeout is due at this deadline too.
            return Some(VotorEvent::TimeoutCrashedLeader(*self.slots.start()));
        }

        let slot = self.slots.next()?;
        if !self.slots.is_empty() {
            self.deadline = self.deadline.checked_add(self.delta_block).unwrap();
        }
        Some(VotorEvent::Timeout(slot))
    }

    fn next_fire(&self) -> Option<Instant> {
        (!self.slots.is_empty()).then_some(self.deadline)
    }
}

/// Maintains all active timer states for windows of slots.
pub(super) struct Timers {
    delta_timeout: Duration,
    /// Timers are indexed by slots.
    timers: HashMap<Slot, TimerState>,
    /// A min heap based on the time the next timer state might be ready.
    heap: BinaryHeap<Reverse<(Instant, Slot)>>,
    /// Stats for the timer manager.
    stats: TimerManagerStats,
}

impl Timers {
    pub(super) fn new(delta_timeout: Duration) -> Self {
        Self {
            delta_timeout,
            timers: HashMap::new(),
            heap: BinaryHeap::new(),
            stats: TimerManagerStats::new(),
        }
    }

    /// Call to set timeouts for a new window of slots.
    /// If `standstill_slot` is provided, timeouts are extended by 5% for each leader window
    /// since standstill started.
    pub(super) fn set_timeouts(
        &mut self,
        slot: Slot,
        now: Instant,
        standstill_slot: Option<Slot>,
        delta_first_block: Duration,
        delta_block: Duration,
    ) -> bool {
        assert!(delta_first_block <= delta_block);
        assert_eq!(self.heap.len(), self.timers.len());
        let timeout_config = TimeoutConfig {
            delta_timeout: self.delta_timeout,
            delta_first_block,
            delta_block,
        }
        .scaled(slot, standstill_slot);
        let (timer, next_fire) = TimerState::new(slot, timeout_config, now);
        // It is possible that this slot already has a timer set e.g. if there
        // are multiple ParentReady for the same slot.  Do not insert new timer then.
        let mut new_timer_inserted = false;
        self.timers.entry(slot).or_insert_with(|| {
            self.heap.push(Reverse((next_fire, slot)));
            new_timer_inserted = true;
            timer
        });
        self.stats
            .incr_timeout_count_with_heap_size(self.heap.len(), new_timer_inserted);
        new_timer_inserted
    }

    /// Call to make progress on the timer states.  If there are still active
    /// timer states, returns when the earliest one might become ready.
    pub(super) fn progress(&mut self, now: Instant) -> (Option<Instant>, Vec<VotorEvent>) {
        assert_eq!(self.heap.len(), self.timers.len());
        let mut ret_events = vec![];
        while let Some(&Reverse((deadline, slot))) = self.heap.peek()
            && deadline <= now
        {
            self.heap.pop();
            let mut timer = self.timers.remove(&slot).unwrap();
            if let Some(event) = timer.progress(now) {
                ret_events.push(event);
            }
            if let Some(next_fire) = timer.next_fire() {
                self.heap.push(Reverse((next_fire, slot)));
                assert!(self.timers.insert(slot, timer).is_none());
            }
        }
        let next_fire = self.heap.peek().map(|&Reverse((deadline, _))| deadline);
        (next_fire, ret_events)
    }

    #[cfg(test)]
    pub(super) fn stats(&self) -> TimerManagerStats {
        self.stats.clone()
    }

    #[cfg(test)]
    pub(super) fn is_timeout_set(&self, slot: Slot) -> bool {
        self.timers.contains_key(&slot)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::common::{DELTA_TIMEOUT, HANDOVER_COMPENSATION},
        solana_clock::DEFAULT_MS_PER_SLOT,
    };

    #[test]
    fn timer_state_machine() {
        let one_micro = Duration::from_micros(1);
        let now = Instant::now();
        let slot = 0;
        let timeout_config = TimeoutConfig {
            delta_timeout: one_micro,
            delta_first_block: one_micro,
            delta_block: one_micro,
        }
        .scaled(slot, None);
        let (mut timer_state, next_fire) = TimerState::new(slot, timeout_config, now);

        assert!(matches!(
            timer_state.progress(next_fire).unwrap(),
            VotorEvent::TimeoutCrashedLeader(0)
        ));

        assert!(matches!(
            timer_state
                .progress(timer_state.next_fire().unwrap())
                .unwrap(),
            VotorEvent::Timeout(0)
        ));

        assert!(matches!(
            timer_state
                .progress(timer_state.next_fire().unwrap())
                .unwrap(),
            VotorEvent::Timeout(1)
        ));

        assert!(matches!(
            timer_state
                .progress(timer_state.next_fire().unwrap())
                .unwrap(),
            VotorEvent::Timeout(2)
        ));

        assert!(matches!(
            timer_state
                .progress(timer_state.next_fire().unwrap())
                .unwrap(),
            VotorEvent::Timeout(3)
        ));
        assert!(timer_state.next_fire().is_none());
    }

    #[test]
    fn timers_progress() {
        let one_micro = Duration::from_micros(1);
        let now = Instant::now();
        let mut timers = Timers::new(one_micro);
        let (duration, events) = timers.progress(now);
        assert!(duration.is_none());
        assert!(events.is_empty());
        let delta_block = Duration::from_millis(DEFAULT_MS_PER_SLOT);

        timers.set_timeouts(0, now, None, delta_block, delta_block);

        let first_deadline = now + one_micro + delta_block;
        let (next_fire, mut all_events) = timers.progress(first_deadline);
        assert_eq!(next_fire, Some(first_deadline + delta_block));
        let (next_fire, events) = timers.progress(first_deadline + 3 * delta_block);
        assert!(next_fire.is_none());
        all_events.extend(events);
        assert!(matches!(
            all_events.remove(0),
            VotorEvent::TimeoutCrashedLeader(0)
        ));
        assert!(matches!(all_events.remove(0), VotorEvent::Timeout(0)));
        assert!(matches!(all_events.remove(0), VotorEvent::Timeout(1)));
        assert!(matches!(all_events.remove(0), VotorEvent::Timeout(2)));
        assert!(matches!(all_events.remove(0), VotorEvent::Timeout(3)));
        assert!(all_events.is_empty());
        let stats = timers.stats();
        assert_eq!(stats.set_timeout_count(), 1);
        assert_eq!(stats.set_timeout_succeed_count(), 1);
        assert_eq!(stats.max_heap_size(), 1);
    }

    #[test]
    fn default_timeout_schedule_matches_slot_pacing() {
        let now = Instant::now();
        let delta_block = Duration::from_millis(DEFAULT_MS_PER_SLOT);
        assert_eq!(delta_block, Duration::from_millis(300));

        let timeout_config = TimeoutConfig {
            delta_timeout: DELTA_TIMEOUT,
            delta_first_block: delta_block,
            delta_block,
        }
        .scaled(0, None);
        let (mut timer_state, next_fire) = TimerState::new(0, timeout_config, now);

        // A crashed leader is declared `delta_timeout` after their first FEC set was due.
        let first_deadline = now + DELTA_TIMEOUT + delta_block;
        assert_eq!(next_fire, first_deadline);
        assert!(matches!(
            timer_state.progress(first_deadline).unwrap(),
            VotorEvent::TimeoutCrashedLeader(0)
        ));

        assert_eq!(timer_state.next_fire().unwrap(), first_deadline);
        assert!(matches!(
            timer_state.progress(first_deadline).unwrap(),
            VotorEvent::Timeout(0)
        ));

        // Every subsequent block in the window then gets one more `delta_block`.
        let second_deadline = first_deadline + delta_block;
        assert_eq!(timer_state.next_fire().unwrap(), second_deadline);
        assert!(matches!(
            timer_state.progress(second_deadline).unwrap(),
            VotorEvent::Timeout(1)
        ));

        assert_eq!(
            timer_state.next_fire().unwrap(),
            second_deadline + delta_block
        );
    }

    #[test]
    fn handover_compensation_shifts_window_timeouts() {
        let now = Instant::now();
        for (slot_ms, first_slot_ms) in [(400, 375), (350, 325), (300, 275), (250, 225), (200, 175)]
        {
            let delta_block = Duration::from_millis(slot_ms);
            let delta_first_block = delta_block - HANDOVER_COMPENSATION;
            let timeout_config = TimeoutConfig {
                delta_timeout: DELTA_TIMEOUT,
                delta_first_block,
                delta_block,
            };
            let (mut timer_state, next_fire) = TimerState::new(0, timeout_config, now);

            let first_deadline = now + DELTA_TIMEOUT + Duration::from_millis(first_slot_ms);
            assert_eq!(next_fire, first_deadline);
            assert!(matches!(
                timer_state.progress(first_deadline),
                Some(VotorEvent::TimeoutCrashedLeader(0))
            ));
            for slot in 0..=last_of_consecutive_leader_slots(0) {
                let deadline = first_deadline + delta_block * slot as u32;
                assert_eq!(timer_state.next_fire(), Some(deadline));
                assert!(
                    timer_state
                        .progress(deadline - Duration::from_nanos(1))
                        .is_none()
                );
                assert!(matches!(
                    timer_state.progress(deadline),
                    Some(VotorEvent::Timeout(timed_out_slot)) if timed_out_slot == slot
                ));
            }
            assert!(timer_state.next_fire().is_none());
        }
    }

    #[test]
    fn timer_state_with_multiplier() {
        // Test that timeout multiplier correctly extends the timeout duration
        let delta_timeout = Duration::from_millis(100);
        let delta_first_block = Duration::from_millis(10);
        let delta_block = Duration::from_millis(50);
        let now = Instant::now();
        let slot = 0;

        let timeout_config = TimeoutConfig {
            delta_timeout,
            delta_first_block,
            delta_block,
        }
        // 1 leader window standstill -> 1.05x multiplier
        .scaled(NUM_CONSECUTIVE_LEADER_SLOTS.get() as Slot, Some(0));
        let (mut timer_state, next_fire) = TimerState::new(slot, timeout_config, now);

        let expected_first_fire = now + Duration::from_millis(105) + delta_first_block;
        assert!(
            next_fire >= expected_first_fire - Duration::from_micros(100)
                && next_fire <= expected_first_fire + Duration::from_micros(100),
            "Expected first fire around {expected_first_fire:?}, got {next_fire:?}",
        );

        // Progress the timer to get TimeoutCrashedLeader
        assert!(matches!(
            timer_state.progress(next_fire).unwrap(),
            VotorEvent::TimeoutCrashedLeader(0)
        ));

        assert_eq!(timer_state.next_fire(), Some(next_fire));
        assert!(matches!(
            timer_state.progress(next_fire),
            Some(VotorEvent::Timeout(0))
        ));
        assert_eq!(timer_state.next_fire(), Some(next_fire + delta_block));
    }

    #[test]
    fn test_calculate_timeout_multiplier() {
        // No standstill - multiplier should be 1.0
        assert_eq!(calculate_timeout_multiplier(100, None), 1.0);

        // Standstill at slot 0
        // At slot 0 (same slot) - 0 leader windows passed
        assert_eq!(calculate_timeout_multiplier(0, Some(0)), 1.0);

        // At slot 4 (1 leader window = 4 slots) - 1.05^1
        let multiplier = calculate_timeout_multiplier(4, Some(0));
        assert!((multiplier - 1.05).abs() < 0.001);

        // At slot 8 (2 leader windows) - 1.05^2
        let multiplier = calculate_timeout_multiplier(8, Some(0));
        assert!((multiplier - 1.1025).abs() < 0.001);

        // At slot 40 (10 leader windows) - 1.05^10
        let multiplier = calculate_timeout_multiplier(40, Some(0));
        let expected = 1.05_f64.powi(10);
        assert!((multiplier - expected).abs() < 0.001);

        // Standstill at slot 20, current slot 28 (2 leader windows)
        let multiplier = calculate_timeout_multiplier(28, Some(20));
        assert!((multiplier - 1.1025).abs() < 0.001);
    }

    #[test]
    fn timer_state_caps_at_max_timeout() {
        let now = Instant::now();
        let delta_block = Duration::from_millis(DEFAULT_MS_PER_SLOT);

        let timeout_config = TimeoutConfig {
            delta_timeout: DELTA_TIMEOUT,
            delta_first_block: delta_block,
            delta_block,
        }
        // ensure a large multiplier that would exceed MAX_TIMEOUT
        .scaled(1000, Some(0));
        let (mut timer_state, next_fire) = TimerState::new(1000, timeout_config, now);

        let expected_first_fire = now + MAX_TIMEOUT + delta_block;
        assert_eq!(next_fire, expected_first_fire);

        // Progress the timer to get TimeoutCrashedLeader
        assert!(matches!(
            timer_state.progress(next_fire).unwrap(),
            VotorEvent::TimeoutCrashedLeader(1000)
        ));

        assert_eq!(timer_state.next_fire(), Some(next_fire));
    }
}
