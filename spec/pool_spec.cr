require "./spec_helper"

class ShouldSleepingOp
  @is_sleeping = false
  getter is_sleeping
  getter sleep_happened

  def initialize
    @sleep_happened = Channel(Nil).new
  end

  def should_sleep(&)
    s = self
    @is_sleeping = true
    spawn do
      sleep 100.milliseconds
      s.is_sleeping.should be_true
      s.sleep_happened.send(nil)
    end
    yield
    @is_sleeping = false
  end

  def wait_for_sleep
    @sleep_happened.receive
  end
end

class WaitFor
  def initialize
    @channel = Channel(Nil).new
  end

  def wait
    @channel.receive
  end

  def check
    @channel.send(nil)
  end
end

class Closable
  include DB::Disposable
  property before_checkout_called : Bool = false
  property after_release_called : Bool = false

  property on_close : Proc(Nil)?

  protected def do_close
    on_close.try &.call
  end

  def before_checkout
    @before_checkout_called = true
  end

  def after_release
    @after_release_called = true
  end
end

private class ControlledCheckoutPool < DB::Pool(Closable)
  # This special pool lets us mock some of the pool's behavior for testing checkout/release race conditions.
  property before_wait : Proc(Nil)?
  property now = Time::Span.zero

  def send_stale_notification
    # Simulate a notification whose resource another waiter has already claimed,
    # because it will send to @availability_channel regardless of whether there's an available resource.
    sync { notify_waiter }
  end

  private def monotonic_time
    @now
  end

  private def wait_for_available(deadline)
    # This lets us insert code in the gap between checkout unlocking the mutex and wait_for_available starting to receive.
    # This lets us catch the race condition where a notification was lost because the wait_for_available hadn't started receiving yet when another checkout released a resource.
    @before_wait.try &.call

    super
  end
end

private class NewResourceIsUnavailablePool < DB::Pool(Closable)
  # This pool is used to add an assertion in #build_resource to catch a previous bug
  # where a second checkout could take a resource before its creator claimed it.
  private def build_resource : Closable
    resource = super

    # build_resource runs factory.call outside of the pool's mutex.
    # In the bug, the resource used to briefly be available to other checkouts,
    # leading to duplicate checkouts of the same resource instance!
    # Assert that it isn't available to other checkouts yet:
    is_available?(resource).should be_false

    resource
  end
end

private def checkout_async(pool)
  result = Channel(Closable | Exception).new(1)
  spawn do
    result.send(pool.checkout)
  rescue ex
    result.send(ex)
  end
  result
end

private def receive_result(channel)
  select
  when result = channel.receive
    raise result if result.is_a?(Exception)
    result
  when timeout(2.seconds)
    # It's important that receive_result's timeout is 2 seconds, much shorter than the test pool's checkout_timeout = 30.0 seconds.
    # In the case where this second checkout isn't notified, receive_result will timeout and raise an exception, failing this spec.
    # In the success case, the second checkout will receive the notification and receive_result will return the fresh resource immediately.
    fail "Timed out waiting for the pool spec to finish"
  end
end

private def create_pool(**options, &factory : -> T) forall T
  DB::Pool.new(DB::Pool::Options.new(**options), &factory)
end

private def wait_for_waiting_checkout(pool)
  # Wait until some other Fiber is blocked and waiting on a checkout in wait_for_available
  until pool.stats.waiting_checkouts == 1
    Fiber.yield
  end
end

describe DB::Pool do
  it "should use proc to create objects" do
    block_called = 0
    pool = create_pool(initial_pool_size: 3) { block_called += 1; Closable.new }
    block_called.should eq(3)
  end

  it "should get resource" do
    pool = create_pool { Closable.new }
    resource = pool.checkout
    resource.should be_a Closable
    resource.before_checkout_called.should be_true
  end

  it "should be available if not checkedout" do
    resource = uninitialized Closable
    pool = create_pool(initial_pool_size: 1) { resource = Closable.new }
    pool.is_available?(resource).should be_true
  end

  it "should not be available if checkedout" do
    pool = create_pool { Closable.new }
    resource = pool.checkout
    pool.is_available?(resource).should be_false
  end

  it "should be available if returned" do
    pool = create_pool { Closable.new }
    resource = pool.checkout
    resource.after_release_called.should be_false
    pool.release resource
    pool.is_available?(resource).should be_true
    resource.after_release_called.should be_true
  end

  it "should wait for available resource" do
    pool = create_pool(max_pool_size: 1, initial_pool_size: 1) { Closable.new }

    b_cnn_request = ShouldSleepingOp.new
    wait_a = WaitFor.new
    wait_b = WaitFor.new

    spawn do
      a_cnn = pool.checkout
      b_cnn_request.wait_for_sleep
      pool.release a_cnn

      wait_a.check
    end

    spawn do
      b_cnn_request.should_sleep do
        pool.checkout
      end

      wait_b.check
    end

    wait_a.wait
    wait_b.wait
  end

  it "should create new if max was not reached" do
    block_called = 0
    pool = create_pool(max_pool_size: 2, initial_pool_size: 1) { block_called += 1; Closable.new }
    block_called.should eq 1
    pool.checkout
    block_called.should eq 1
    pool.checkout
    block_called.should eq 2
  end

  it "should reuse returned resources" do
    all = [] of Closable
    pool = create_pool(max_pool_size: 2, initial_pool_size: 1) { Closable.new.tap { |c| all << c } }
    pool.checkout
    b1 = pool.checkout
    pool.release b1
    b2 = pool.checkout

    b1.should eq b2
    all.size.should eq 2
  end

  it "should close available and total" do
    all = [] of Closable
    pool = create_pool(max_pool_size: 2, initial_pool_size: 1) { Closable.new.tap { |c| all << c } }
    a = pool.checkout
    b = pool.checkout
    pool.release b
    all.size.should eq 2

    all[0].closed?.should be_false
    all[1].closed?.should be_false
    pool.close
    all[0].closed?.should be_true
    all[1].closed?.should be_true
  end

  it "should close all resources even when they discard themselves" do
    resources = [] of Closable
    pool = create_pool(initial_pool_size: 3) { Closable.new.tap { |resource| resources << resource } }
    resources.each do |resource|
      resource.on_close = -> { pool.delete(resource); nil }
    end

    pool.close

    resources.all?(&.closed?).should be_true
    pool.stats.open_connections.should eq 0
    pool.stats.idle_connections.should eq 0
  end

  it "should timeout" do
    pool = create_pool(max_pool_size: 1, checkout_timeout: 0.1) { Closable.new }
    pool.checkout
    expect_raises DB::PoolTimeout do
      pool.checkout
    end
    pool.stats.waiting_checkouts.should eq 0
  end

  it "should be able to release after a timeout" do
    pool = create_pool(max_pool_size: 1, checkout_timeout: 0.1) { Closable.new }
    a = pool.checkout
    pool.checkout rescue nil
    pool.release a
  end

  it "should close if max idle amount is reached" do
    all = [] of Closable
    pool = create_pool(max_pool_size: 3, max_idle_pool_size: 1) { Closable.new.tap { |c| all << c } }
    pool.checkout
    pool.checkout
    pool.checkout

    all.size.should eq 3
    all.any?(&.closed?).should be_false
    pool.release all[0]

    all.any?(&.closed?).should be_false
    pool.release all[1]

    all[0].closed?.should be_false
    all[1].closed?.should be_true
    all[2].closed?.should be_false
  end

  it "should allow a resource to discard itself when release closes it" do
    # With max_idle_pool_size=0, the resource will be closed and deleted immediately during release.
    pool = create_pool(max_pool_size: 1, max_idle_pool_size: 0) { Closable.new }
    resource = pool.checkout

    # While holding the mutex:
    # release calls resource.close,
    # which calls DB::Connection#do_close,
    # which calls DB::Database#discard,
    # which tries to deregister itself from the pool by calling pool.delete(resource),
    # which requires a reentrant hold of the pool's mutex.
    resource.on_close = -> { pool.delete(resource); nil }
    pool.release resource

    resource.closed?.should be_true
    pool.stats.open_connections.should eq 0
  end

  it "should not return closed resources to the pool" do
    pool = create_pool(max_pool_size: 1, max_idle_pool_size: 1) { Closable.new }

    # pool size 1 should be reusing the one resource
    resource1 = pool.checkout
    pool.release resource1
    resource2 = pool.checkout
    resource1.should eq resource2

    # it should not return a closed resource to the pool
    resource2.close
    pool.release resource2

    resource2 = pool.checkout
    resource1.should_not eq resource2
  end

  it "should never make a new resource available to a second checkout" do
    # Catch regression: a double-checkout race condition was possible because (non-initial) @factory.call runs outside of the pool's mutex.
    # In the bug, build_resource made the new resource briefly available to other checkouts before claiming it.
    options = DB::Pool::Options.new(initial_pool_size: 0)
    pool = NewResourceIsUnavailablePool.new(options) { Closable.new }
    # The useful assertion for this spec is in NewResourceIsUnavailablePool#build_resource.
    pool.checkout { |resource| pool.is_available?(resource).should be_false }
  end

  it "should wake a waiter when a closed resource is released" do
    # Catch regression: in the bug, a closed resource was released, but the pool didn't wake an already-waiting checkout.
    pool = create_pool(initial_pool_size: 1, max_pool_size: 1, checkout_timeout: 30.0) { Closable.new }

    resource1 = pool.checkout       # First checkout immediately succeeds because initial_pool_size=1.
    waiting = checkout_async(pool)  # Second checkout: will be blocked in wait_for_available until the first checkout releases the resource.
    wait_for_waiting_checkout(pool) # Give the second checkout a chance to get blocked in wait_for_available.

    # Release a closed resource.
    resource1.close
    pool.release resource1

    resource2 = receive_result(waiting)

    # Should get a fresh resource, not the closed one.
    resource2.should_not be(resource1)
    resource2.closed?.should be_false
  end

  it "should wake a waiter when the idle limit forces release to close a resource" do
    # Catch regression: similar to above, but when the resource is closed in release due to the max_idle_pool_size limit,
    # rather than being closed on its own.
    pool = create_pool(max_pool_size: 1, max_idle_pool_size: 0, checkout_timeout: 30.0) { Closable.new }

    resource1 = pool.checkout
    waiting = checkout_async(pool)
    wait_for_waiting_checkout(pool)

    pool.release resource1
    # Due to the max_idle_pool_size=0, resource1 will be closed and deleted immediately during release.

    resource2 = receive_result(waiting)
    resource1.closed?.should be_true
    resource2.should_not be(resource1)
    resource2.closed?.should be_false
  end

  it "should wake a waiter when a connection discards itself without a release" do
    pool = create_pool(max_pool_size: 1, checkout_timeout: 30.0) { Closable.new }
    resource1 = pool.checkout
    # DB::Connection#do_close can discard a connection from the pool without a subsequent release.
    resource1.on_close = -> { pool.delete(resource1); nil }
    waiting = checkout_async(pool)
    wait_for_waiting_checkout(pool)

    # Close but don't release resource1, while the second checkout is blocked in wait_for_available.
    resource1.close

    resource2 = receive_result(waiting)
    resource2.should_not be(resource1)
    resource2.closed?.should be_false
  end

  it "shouldn't lose a notification when another checkout's release happens before wait_for_available starts receiving" do
    # Catch regression: in this race condition bug, wait_for_available didn't wake up when another checkout released
    # in the small gap after this one released the mutex but before it started receiving.
    options = DB::Pool::Options.new(max_pool_size: 1, checkout_timeout: 30.0)
    pool = ControlledCheckoutPool.new(options) { Closable.new }

    resource = pool.checkout # First checkout

    # Before the second checkout, set a callback that releases the first checkout
    # while we're in the second checkout's gap between unlocking the mutex and starting wait_for_available's receive.
    pool.before_wait = -> { pool.release resource }

    receive_result(checkout_async(pool)).should be(resource)
  end

  it "should make a fresh checkout wait when an earlier checkout is waiting" do
    # Catches regression: in the bug, a checkout that's already waiting could be preempted by a new checkout that's not yet waiting, leading to starvation.
    options = DB::Pool::Options.new(max_pool_size: 1, checkout_timeout: 30.0)
    pool = ControlledCheckoutPool.new(options) { Closable.new }
    resource = pool.checkout # First checkout
    ready = Channel(Nil).new
    resume_second_checkout = Channel(Nil).new
    resume_third_checkout = Channel(Nil).new

    # Configure the second checkout to pause in wait_for_available until we send a signal on resume_second_checkout.
    pool.before_wait = -> { ready.send(nil); resume_second_checkout.receive? }
    second_checkout = checkout_async(pool) # spawn second checkout
    receive_result(ready)

    # The second checkout is now waiting in wait_for_available, but not yet in receive
    # Release the resource from the first checkout back to the pool.
    pool.release(resource)
    pool.stats.waiting_checkouts.should eq(1)
    pool.stats.idle_connections.should eq(1)
    pool.stats.in_flight_connections.should eq(0)
    pool.stats.open_connections.should eq(1)

    # Even though the first checkout has released the resource and it's now idle,
    # the third checkout must wait because the second checkout is already waiting.
    pool.before_wait = -> { ready.send(nil); resume_third_checkout.receive? }
    third_checkout = checkout_async(pool) # spawn third checkout

    begin
      # Assert that the third checkout is now waiting in wait_for_available,
      # rather than bypassing the availability_channel and grabbing the idle resource from the pool directly.
      receive_result(ready)
      pool.stats.waiting_checkouts.should eq(2)
      pool.stats.idle_connections.should eq(1)

      # Let the second checkout receive the notification and grab the idle resource from the pool.
      resume_second_checkout.close
      second_checkout_result = receive_result(second_checkout)
      second_checkout_result.should be(resource)
      second_checkout_result.closed?.should be_false

      pool.stats.waiting_checkouts.should eq(1)
      pool.stats.idle_connections.should eq(0)
      pool.stats.in_flight_connections.should eq(0)
      pool.stats.open_connections.should eq(1)

      # Release the second checkout's resource back to the pool.
      pool.release(second_checkout_result)

      pool.stats.waiting_checkouts.should eq(1)
      pool.stats.idle_connections.should eq(1)
      pool.stats.in_flight_connections.should eq(0)
      pool.stats.open_connections.should eq(1)
    ensure
      resume_second_checkout.close unless resume_second_checkout.closed?

      # Let the third checkout's wait_for_available start receiving.
      resume_third_checkout.close
    end

    # The third checkout should receive the resource and succeed.
    third_checkout_result = receive_result(third_checkout)
    third_checkout_result.should be(resource)
    third_checkout_result.closed?.should be_false

    pool.stats.waiting_checkouts.should eq(0)
    pool.stats.idle_connections.should eq(0)
    pool.stats.in_flight_connections.should eq(0)
    pool.stats.open_connections.should eq(1)
  end

  it "should check for an idle resource one last time at the checkout deadline" do
    options = DB::Pool::Options.new(max_pool_size: 1, checkout_timeout: 0.1)
    pool = ControlledCheckoutPool.new(options) { Closable.new }
    resource = pool.checkout # First checkout succeeds

    # Set up the 2nd timeout so that just as it enters wait_for_available,
    # the first checkout releases the resource, and sets the current time to be past the deadline.
    pool.before_wait = -> {
      pool.release resource       # simulate that the first checkout released the resource
      pool.now = 200.milliseconds # greater than checkout_timeout = 0.1 seconds
      nil
    }

    # Second checkout: should succeed even though its deadline has passed,
    # because it does one final check for an idle resource before raising a DB::PoolTimeout.
    pool.checkout.should be(resource)
    pool.stats.waiting_checkouts.should eq 0
  end

  it "should keep the original checkout's timeout deadline after wait_for_available gets a stale notification" do
    # Catches regression: in the bug, a stale notification was sent, wait_for_available woke up, but found nothing available,
    # so it entered another wait_for_available and reapplied the same timeout, leading to undesired timeout extension.
    options = DB::Pool::Options.new(max_pool_size: 1, checkout_timeout: 2.0)
    pool = ControlledCheckoutPool.new(options) { Closable.new }
    pool.checkout # First checkout succeeds

    # Configure the second checkout to simulate the stale notification case:
    pool.before_wait = -> {
      # A third call would mean the checkout kept waiting past its original two-second deadline.
      pool.now.should be < 2.seconds

      # Simulate a stale notification, so we get woken up again, but still find nothing available.
      pool.send_stale_notification

      # Simulate one second passing each time we enter wait_for_available.
      pool.now += 1.second
      nil
    }

    # The stale notification halfway through the wait shouldn't restart the two-second timeout.
    # The second checkout should raise DB::PoolTimeout at its original two-second deadline.
    # (Without the pool.now.should be < 2.seconds assertion above, the old implementation would loop forever,
    # because each stale notification would restart the two-second timeout.)
    expect_raises(DB::PoolTimeout) { pool.checkout }
    pool.now.should eq 2.seconds
    pool.stats.waiting_checkouts.should eq 0
  end

  it "should wake a waiter when a connection attempt fails" do
    # Catches regression: in the bug, an error during build_resource didn't wake up a waiting checkout.
    started = Channel(Nil).new
    refuse = Channel(Nil).new
    attempts = 0

    # With initial_pool_size=0, the first checkout will have to call build_resource.
    # Simulate a slow connection attempt which will eventually fail, but only after the second checkout is waiting.
    pool = create_pool(initial_pool_size: 0, max_pool_size: 1, checkout_timeout: 30.0) do
      attempts += 1
      # First checkout will fail.
      if attempts == 1
        # Let the spec know we're in the factory, then wait for it to tell us to refuse the connection.
        started.send(nil)
        refuse.receive?
        raise DB::ConnectionRefused.new("unreachable")
      end

      # Second checkout will succeed.
      Closable.new
    end

    # Spawn first checkout and wait for it to be in the factory block.
    result = checkout_async(pool)
    receive_result(started)

    # Second checkout: since max_pool_size=1, it has to wait in wait_for_available until the first checkout fails.
    waiting = checkout_async(pool)
    wait_for_waiting_checkout(pool)

    # Now that the second checkout is waiting, let the first connection attempt fail, raising DB::ConnectionRefused in its factory block.
    refuse.close

    expect_raises(DB::ConnectionRefused) { receive_result(result) }

    # The first checkout failed, which frees up the only spot in the pool.
    # There's no resource to release here, so build_resource itself has to wake up the second checkout.
    # (If it doesn't, receive_result will time out after 2 seconds, well before the pool's 30-second checkout_timeout.)

    # The second checkout should wake up and successfully get the resource.
    receive_result(waiting).closed?.should be_false

    # This should be the only resource in the pool.
    pool.stats.open_connections.should eq 1
    pool.stats.idle_connections.should eq 0
    pool.stats.in_flight_connections.should eq 0
    pool.stats.waiting_checkouts.should eq 0
  end

  [0, 1, 8].each do |idle_limit|
    it "should wake eight waiters with one buffered notification and max_idle_pool_size=#{idle_limit}" do
      # What happens if we release 8 resources before any of the 8 waiting checkouts start receiving?
      # Only the first notification fits in @availability_channel, so each checkout has to wake up another one while there's still capacity.
      #   - max_idle_pool_size=0: All 8 resources are closed on release, so all 8 checkouts have to call build_resource.
      #   - max_idle_pool_size=1: The first checkout gets the one idle resource. The other 7 have to call build_resource.
      #   - max_idle_pool_size=8: All 8 checkouts can reuse the original resources.

      ready = Channel(Nil).new
      resume = Channel(Nil).new
      connecting = Channel(Nil).new(8)
      finish_connecting = Channel(Nil).new

      # Let the factory create the initial 8 resources immediately. By the time we need any replacements, resume will be closed.
      options = DB::Pool::Options.new(initial_pool_size: 8, max_pool_size: 8, max_idle_pool_size: idle_limit, checkout_timeout: 30.0)
      pool = ControlledCheckoutPool.new(options) do
        if resume.closed?
          # Let the spec know we've started opening a new connection, then wait for permission to finish.
          connecting.send(nil)
          finish_connecting.receive?
        end
        Closable.new
      end

      # First 8 checkouts:
      # Check out all 8 resources so the next 8 checkouts will have to wait.
      original_resources = Array.new(8) { pool.checkout }
      # These should all succeed.
      pool.stats.open_connections.should eq(8)
      pool.stats.idle_connections.should eq(0)
      pool.stats.in_flight_connections.should eq(0)
      pool.stats.waiting_checkouts.should eq(0)

      # Before we start the second group of 8 checkouts, which will have to wait for resources to be released,
      # configure the pool so that their wait_for_available blocks will pause and wait for a "resume" signal.
      pool.before_wait = -> {
        ready.send(nil)
        resume.receive?
      }
      # Second 8 checkouts:
      results = Array.new(8) { checkout_async(pool) }

      # Wait for all 8 checkouts to be blocked on wait_for_available.
      8.times { receive_result(ready) }
      pool.stats.waiting_checkouts.should eq(8)

      # While all 8 checkouts are still blocked on resume, release all 8 of the original resources.
      original_resources.each { |resource| pool.release(resource) }

      # Now let all 8 checkouts start receiving. Only one of them will receive the single buffered notification on @availability_channel.
      resume.close

      # We'll be able to reuse idle_limit of the original resources, so we need to start (8 - idle_limit) replacement connections.
      # Start every replacement connection before allowing any factory to finish.
      # This checks that build_resource wakes up the next waiter *before* calling the factory, so that new connections can be established in parallel.
      # (If build_resource waited until the factory returned, this spec would instead be stuck waiting for the next connection attempt to start.)
      begin
        (8 - idle_limit).times { receive_result(connecting) }

        # Once all replacements have started, they count as in flight, not waiting.
        if idle_limit < 8
          pool.stats.waiting_checkouts.should eq(0)
          pool.stats.in_flight_connections.should eq(8 - idle_limit)
        end
      ensure
        # Tell the replacement factories to finish and succeed.
        finish_connecting.close
      end

      # All 8 checkouts should have succeeded, each with a different, open resource.
      # Exactly max_idle_pool_size of those resources should be the ones we originally checked out.
      acquired = results.map { |result| receive_result(result) }
      acquired.uniq.size.should eq(8)
      acquired.any?(&.closed?).should be_false
      (acquired & original_resources).size.should eq(idle_limit)

      # Pool stats should show all connections are in use.
      pool.stats.open_connections.should eq(8)
      pool.stats.waiting_checkouts.should eq(0)
      pool.stats.idle_connections.should eq(0)
      pool.stats.in_flight_connections.should eq(0)
    end
  end

  it "should create resource after max_pool was reached if idle forced some close up" do
    all = [] of Closable
    pool = create_pool(max_pool_size: 3, max_idle_pool_size: 1) { Closable.new.tap { |c| all << c } }
    pool.checkout
    pool.checkout
    pool.checkout
    pool.release all[0]
    pool.release all[1]
    pool.checkout
    pool.checkout

    all.size.should eq 4
  end

  it "preserves the original cause when retries are exhausted" do
    pool = create_pool(retry_attempts: 1, retry_delay: 0.0) { Closable.new }
    original = DB::ConnectionRefused.new("unreachable")

    error = expect_raises(DB::PoolRetryAttemptsExceeded) do
      pool.retry { raise original }
    end

    error.cause.should be(original)
  end
end
