//! Optional receiver-clock leases. Event timestamps never prove liveness.
use super::*;

impl Source {
    pub(super) fn terminal(&self) -> bool {
        self.finished || self.expired
    }

    pub(super) fn lifecycle(&self, timeout: Option<Duration>) -> &'static str {
        if self.retired {
            return "retired";
        }
        if self.finished {
            return "finished";
        }
        match (timeout, self.last_contact) {
            (Some(limit), Some(last)) if last.elapsed() >= limit / 2 => "suspect",
            (Some(_), None) => "waiting",
            _ => "active",
        }
    }
}

impl State {
    // Start all lanes together at first contact, including after a reopen. Provisioning
    // and time spent offline must not consume the timeout.
    pub(super) fn touch(&mut self, source: usize) {
        if self.producer_timeout.is_none() || self.sources[source].terminal() {
            return;
        }
        let now = Instant::now();
        if !self.leases_started {
            for s in &mut self.sources {
                s.last_contact = Some(now);
            }
            self.leases_started = true;
        }
        self.sources[source].last_contact = Some(now);
    }

    pub(super) fn expire_producers(&mut self, now: Instant) -> Result<()> {
        let Some(limit) = self.producer_timeout else {
            return Ok(());
        };
        let mut changed = false;
        for (i, s) in self.sources.iter_mut().enumerate() {
            if s.terminal()
                || !s
                    .last_contact
                    .is_some_and(|t| now.saturating_duration_since(t) >= limit)
            {
                continue;
            }
            // Keep the true last promise. A timeout cannot prove an upper bound
            // on undelivered event times. Active membership and coverage differ.
            s.expired = true;
            s.retired = true;
            self.gaps.push(json!({
                "kind":"producer_timeout", "source":i, "epoch":s.epoch,
                "after_sequence":s.seq, "watermark_us":s.watermark,
                "min_second":s.watermark / 1_000_000, "max_second":null,
                "coverage":"unknown", "timeout_ms":limit.as_millis() as u64,
                "retirement_frontier":self.frontier
            }));
            changed = true;
        }
        if changed {
            self.notify(-1, "coverage");
            self.advance()?;
            self.checkpoint()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_is_opt_in_and_does_not_run_during_provisioning() {
        let root = std::env::temp_dir().join(format!("bt-idle-{}", now_inc()));
        fs::create_dir(&root).unwrap();
        let mut cfg = json!({"epochs":[1,1],"run_id":"demo","origin_us":0});
        for timeout in [json!(-1), json!(999), json!("60000"), json!(86400001)] {
            cfg["producer_timeout_ms"] = timeout;
            assert!(State::empty(&root, cfg.clone()).is_err());
        }
        for ms in [0, 60000] {
            cfg["producer_timeout_ms"] = json!(ms);
            let mut s = State::empty(&root, cfg.clone()).unwrap();
            if ms == 0 {
                s.touch(0);
            }
            s.expire_producers(Instant::now() + Duration::from_secs(3600))
                .unwrap();
            assert!(s.gaps.is_empty());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn expiration_releases_old_ranges_and_survives_restart() {
        let root = std::env::temp_dir().join(format!("bt-expire-{}", now_inc()));
        fs::create_dir(&root).unwrap();
        let cfg = json!({"epochs":[1,1],"run_id":"demo","origin_us":0,"producer_timeout_ms":60000,"grace_ms":0});
        let mut s = State::empty(&root, cfg.clone()).unwrap();
        s.sources[1].watermark = 1_000_000;
        s.sources[0].watermark = 120_000_000;
        s.touch(0);
        s.advance().unwrap();
        assert!(!s.missing.is_empty());
        s.sources[1].last_contact = Some(Instant::now() - Duration::from_secs(40));
        assert_eq!(s.sources[1].lifecycle(s.producer_timeout), "suspect");
        s.touch(1);
        assert_eq!(s.sources[1].lifecycle(s.producer_timeout), "active");
        s.sources[1].last_contact = Some(Instant::now() - Duration::from_secs(61));
        s.tick().unwrap();
        s.tick().unwrap();
        assert!(s.missing.is_empty());
        assert!(s.closed.values().all(|b| b.missing.is_empty()));
        assert!(!s.loss(0) && s.loss(1));
        assert!(s.sources[1].expired && !s.sources[1].finished);
        s.mark_clean_shutdown().unwrap();
        drop(s);
        let mut s = State::restore(&root, cfg).unwrap();
        assert_eq!(s.gaps.len(), 1);
        assert!(s.sources[1].expired && s.sources[1].retired);
        assert!(
            s.control(
                "/reconcile",
                json!({"source":1,"incarnation":s.inc,"epoch":1,"accepted_through":0,"lost":[]})
            )
            .is_err()
        );
        assert!(s.control("/watermark",json!({"source":1,"incarnation":s.inc,"epoch":1,"through":0,"before_us":121_000_000})).is_err());
        s.config["grace_ms"] = json!(60000);
        s.sources[0].watermark = 180_000_000;
        s.advance().unwrap();
        assert_eq!(s.frontier, 180);
        drop(s);
        fs::remove_dir_all(root).unwrap();
    }
}
