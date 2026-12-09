# Sidekiq end to end: an embedded Sidekiq with NameoKV as its store.
# Covers enqueue, scheduled jobs (the poller's sorted-set scan), retries
# through the retry set, and the stats/API views. Sidekiq 7+ speaks only
# RESP3 (HELLO 3).
require "sidekiq"
require "sidekiq/api"

URL = ENV.fetch("NAMEOKV_URL", "redis://127.0.0.1:6390")
REDIS = { url: URL }.freeze
Sidekiq.configure_client { |c| c.redis = REDIS }

class Echo
  include Sidekiq::Job

  def perform(key, value)
    Sidekiq.redis { |r| r.call("RPUSH", key, value) }
  end
end

class Flaky
  include Sidekiq::Job
  sidekiq_options retry: 5
  sidekiq_retry_in { 1 }

  def perform(key)
    n = Sidekiq.redis { |r| r.call("INCR", key) }
    raise "attempt #{n}" if n < 3
    Sidekiq.redis { |r| r.call("RPUSH", "done", "flaky:#{n}") }
  end
end

def wait_for(what, timeout: 20)
  deadline = Time.now + timeout
  until (v = yield)
    raise "timed out waiting for #{what}" if Time.now > deadline
    sleep 0.05
  end
  v
end

def check(cond, msg) = (raise "check failed: #{msg}" unless cond)

RedisClient.new(url: URL).call("FLUSHDB")
embed = Sidekiq.configure_embed do |c|
  c.redis = REDIS
  c.concurrency = 3
  c.average_scheduled_poll_interval = 0.5
  c.logger.level = Logger::WARN
end
embed.run

begin
  10.times { |i| Echo.perform_async("out", i.to_s) }
  got = wait_for("10 jobs") do
    v = Sidekiq.redis { |r| r.call("LRANGE", "out", 0, -1) }
    v if v.size == 10
  end
  check(got.sort == (0..9).map(&:to_s).sort, "all jobs ran: #{got}")

  t0 = Time.now
  Echo.perform_in(1, "later", "x")
  wait_for("scheduled job") { Sidekiq.redis { |r| r.call("LPOP", "later") } }
  check(Time.now - t0 >= 0.9, "scheduled job ran early")

  Flaky.perform_async("attempts")
  wait_for("retried job", timeout: 40) { Sidekiq.redis { |r| r.call("LPOP", "done") } }
  check(Sidekiq.redis { |r| r.call("GET", "attempts") } == "3", "three attempts")

  # Sidekiq writes its processed/failed counters only on its heartbeat
  # (flush_stats, every 10 s: Launcher::BEAT_PAUSE), so wait for one that
  # came after the last job instead of checking once.
  stats = nil
  begin
    wait_for("processed and failed counts", timeout: 25) do
      stats = Sidekiq::Stats.new
      stats.processed >= 12 && stats.failed >= 2
    end
  rescue RuntimeError
    check(false, "processed #{stats.processed}, failed #{stats.failed}")
  end
  check(Sidekiq::RetrySet.new.size == 0, "retry set drained")
  check(Sidekiq::ScheduledSet.new.size == 0, "schedule drained")
  check(Sidekiq::ProcessSet.new.size == 1, "one process registered")
  puts "sidekiq: all checks passed"
ensure
  embed.stop
end
