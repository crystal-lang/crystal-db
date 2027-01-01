require "weak_ref"

require "./error"

module DB
  class Pool(T)
    record Options,
      # initial number of connections in the pool
      initial_pool_size : Int32 = 1,
      # maximum amount of connections in the pool (Idle + InUse). 0 means no maximum.
      max_pool_size : Int32 = 0,
      # maximum amount of idle connections in the pool
      max_idle_pool_size : Int32 = 1,
      # seconds to wait before timeout while doing a checkout
      checkout_timeout : Float64 = 5.0,
      # maximum amount of retry attempts to reconnect to the db. See `Pool#retry`
      retry_attempts : Int32 = 1,
      # seconds to wait before a retry attempt
      retry_delay : Float64 = 0.2 do
      def self.from_http_params(params : HTTP::Params, default = Options.new)
        Options.new(
          initial_pool_size: params.fetch("initial_pool_size", default.initial_pool_size).to_i,
          max_pool_size: params.fetch("max_pool_size", default.max_pool_size).to_i,
          max_idle_pool_size: params.fetch("max_idle_pool_size", default.max_idle_pool_size).to_i,
          checkout_timeout: params.fetch("checkout_timeout", default.checkout_timeout).to_f,
          retry_attempts: params.fetch("retry_attempts", default.retry_attempts).to_i,
          retry_delay: params.fetch("retry_delay", default.retry_delay).to_f,
        )
      end
    end

    # Pool configuration

    # initial number of connections in the pool
    @initial_pool_size : Int32
    # maximum amount of connections in the pool (Idle + InUse)
    @max_pool_size : Int32
    # maximum amount of idle connections in the pool
    @max_idle_pool_size : Int32
    # seconds to wait before timeout while doing a checkout
    @checkout_timeout : Float64
    # maximum amount of retry attempts to reconnect to the db. See `Pool#retry`
    @retry_attempts : Int32
    # seconds to wait before a retry attempt
    @retry_delay : Float64

    # Pool state

    # total of open connections managed by this pool
    @total = [] of T
    # connections available for checkout
    @idle = Set(T).new
    # connections waiting to be established (they are not in *@idle* nor in *@total* nor in *@waiting_checkouts*)
    @inflight : Int32
    # checkouts waiting for a connection
    @waiting_checkouts : Int32

    # Sync state

    # communicate that a connection is available for checkout
    @availability_channel : Channel(Nil)
    # global pool mutex
    @mutex : Mutex

    @[Deprecated("Use `#new` with DB::Pool::Options instead")]
    def initialize(initial_pool_size = 1, max_pool_size = 0, max_idle_pool_size = 1, checkout_timeout = 5.0,
                   retry_attempts = 1, retry_delay = 0.2, &factory : -> T)
      initialize(
        Options.new(
          initial_pool_size: initial_pool_size, max_pool_size: max_pool_size,
          max_idle_pool_size: max_idle_pool_size, checkout_timeout: checkout_timeout,
          retry_attempts: retry_attempts, retry_delay: retry_delay),
        &factory)
    end

    def initialize(pool_options : Options = Options.new, &@factory : -> T)
      @initial_pool_size = pool_options.initial_pool_size
      @max_pool_size = pool_options.max_pool_size
      @max_idle_pool_size = pool_options.max_idle_pool_size
      @checkout_timeout = pool_options.checkout_timeout
      @retry_attempts = pool_options.retry_attempts
      @retry_delay = pool_options.retry_delay

      # availability_channel is buffered to cover the race condition gap between a release's send and a checkout's receive.
      @availability_channel = Channel(Nil).new(1)
      @inflight = 0
      @waiting_checkouts = 0

      # Mutex needs to be reentrant because closing a resource in release or close can call delete while already holding the mutex.
      @mutex = Mutex.new(:reentrant)

      @initial_pool_size.times do
        resource = @factory.call
        @total << resource
        @idle << resource
      end
    end

    # close all resources in the pool
    def close : Nil
      sync do
        # Closing a connection can remove it from @total, so iterate over a copy.
        @total.dup.each &.close
        @total.clear
        @idle.clear
      end
    end

    record Stats,
      open_connections : Int32,
      idle_connections : Int32,
      in_flight_connections : Int32,
      max_connections : Int32,
      waiting_checkouts : Int32 = 0

    # Returns stats of the pool
    def stats
      sync do
        Stats.new(
          open_connections: @total.size,
          idle_connections: @idle.size,
          in_flight_connections: @inflight,
          max_connections: @max_pool_size,
          waiting_checkouts: @waiting_checkouts,
        )
      end
    end

    def checkout : T
      res = sync do
        deadline = nil
        timed_out = false

        loop do
          # Check for (or build) a resource immediately if:
          #   - this checkout was already in wait_for_available (deadline is set), OR
          #   - fast-path if no other checkouts are waiting for a connection (@waiting_checkouts is 0)
          # This gives priority to already-waiting checkouts over fresh checkouts, preventing starvation,
          # while still allowing fresh checkouts to proceed immediately if no one is waiting.
          if deadline || @waiting_checkouts == 0
            if resource = pick_available
              @idle.delete resource
              notify_waiter if !@idle.empty? || can_increase_pool?
              break resource
            end

            break build_resource if can_increase_pool?
          end

          # Raise on timeout only after checking for a resource one last time.
          # (This ordering helps in case another checkout got notified but not scheduled yet, such as blocked due
          # to a limited execution context. It allows the checkout which just hit the timeout to cut in line rather than failing.)
          if timed_out
            raise DB::PoolTimeout.new("Could not check out a connection in #{@checkout_timeout} seconds")
          end

          # Register this checkout in @waiting_checkouts so another checkout can't fast-path grab the resource before this one.
          deadline ||= monotonic_time + @checkout_timeout.seconds
          @waiting_checkouts += 1
          begin
            timed_out = unsync { !wait_for_available(deadline) }
          ensure
            @waiting_checkouts -= 1
          end
        end
      end

      if res.responds_to?(:before_checkout)
        res.before_checkout
      end
      res
    end

    def checkout(&block : T ->)
      connection = checkout

      begin
        yield connection
      ensure
        release connection
      end
    end

    def release(resource : T) : Nil
      sync do
        if resource.responds_to?(:closed?) && resource.closed?
          @total.delete(resource)
        elsif can_increase_idle_pool
          @idle << resource
          if resource.responds_to?(:after_release)
            resource.after_release
          end
        else
          resource.close
          @total.delete(resource)
        end

        # Always try to wake a waiting checkout after a release:
        # The released resource was either added to the idle pool, or was closed and deleted,
        # and either way frees a spot for a new checkout.
        notify_waiter
      end
    end

    # :nodoc:
    # Will retry the block if a `ConnectionLost` exception is thrown.
    # It will try to reuse all of the available connection right away,
    # but if a new connection is needed there is a `retry_delay` seconds delay.
    def retry(&)
      current_available = 0
      last_error : Exception? = nil

      sync do
        current_available = @idle.size
        # if the pool hasn't reach the max size, allow 1 attempt
        # to make a new connection if needed without sleeping
        current_available += 1 if can_increase_pool?
      end

      (current_available + @retry_attempts).times do |i|
        begin
          sleep @retry_delay.seconds if i >= current_available
          return yield
        rescue e : PoolResourceLost(T)
          # if the connection is lost it will be closed by
          # the exception to release resources
          # we still need to remove it from the known pool.
          delete(e.resource)
          last_error = e
        rescue e : PoolResourceRefused
          # a ConnectionRefused means a new connection
          # was intended to be created,
          # nothing to do but to retry soon
          last_error = e
        end
      end
      raise PoolRetryAttemptsExceeded.new(cause: last_error)
    end

    # :nodoc:
    def each_resource(&)
      sync do
        @idle.each do |resource|
          yield resource
        end
      end
    end

    # :nodoc:
    def is_available?(resource : T)
      @idle.includes?(resource)
    end

    # :nodoc:
    def delete(resource : T)
      sync do
        removed = @total.delete(resource)
        @idle.delete(resource)

        # A connection may already have discarded itself before retry calls delete.
        notify_waiter if removed
      end
    end

    private def build_resource : T
      @inflight += 1

      # Let another waiter start connecting in a different Fiber
      # while this build_resource's @factory.call is running in this Fiber.
      notify_waiter if can_increase_pool?

      resource = unsync { @factory.call }
      @total << resource
      resource
    rescue ex
      # A failed connection attempt also frees a spot in the pool, so notify anyone waiting.
      notify_waiter
      raise ex
    ensure
      @inflight -= 1
    end

    private def can_increase_pool?
      @max_pool_size == 0 || @total.size + @inflight < @max_pool_size
    end

    private def can_increase_idle_pool
      @idle.size < @max_idle_pool_size
    end

    private def pick_available
      @idle.first?
    end

    private def notify_waiter
      return if @waiting_checkouts == 0

      # We only need to buffer one notification on @availability_channel.
      # We can discard if there's already one pending, rather than blocking.
      # This is okay because each checkout wakes another waiter if capacity remains.
      select
      when @availability_channel.send(nil)
      else
      end
    end

    private def monotonic_time
      {% if Time.class.has_method?(:instant) %}
        Time.instant
      {% else %}
        Time.monotonic
      {% end %}
    end

    private def wait_for_available(deadline) : Bool
      remaining = deadline - monotonic_time
      return false if remaining <= Time::Span.zero

      select
      when @availability_channel.receive
        true
      when timeout(remaining)
        false
      end
    end

    private def sync(&)
      @mutex.lock
      begin
        yield
      ensure
        @mutex.unlock
      end
    end

    private def unsync(&)
      @mutex.unlock
      begin
        yield
      ensure
        @mutex.lock
      end
    end
  end
end
