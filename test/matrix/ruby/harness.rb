# Result reporting for the client matrix, see ../PROTOCOL.md.
require "json"

$stdout.sync = true
FEATURES = []
LOCK = Mutex.new

class NotAvailable < StandardError; end # the SDK has no public API for the feature
class Blocked < StandardError; end      # the feature cannot work with an emulator

def feature(name, note: nil, &test) = FEATURES << [name, note, test]
def na(name, reason) = feature(name) { raise NotAvailable, reason }
def blocked(name, reason) = feature(name) { raise Blocked, reason }

def emit(kind, value)
  LOCK.synchronize { puts "@#{kind} #{value.is_a?(String) ? value : JSON.generate(value)}" }
end

def run_feature((name, note, test))
  result = { feature: name, status: "pass" }
  start = Process.clock_gettime Process::CLOCK_MONOTONIC
  begin
    test.call
    result[:note] = note if note
  rescue NotAvailable => e
    result.update status: "na", reason: e.message
  rescue Blocked => e
    result.update status: "blocked", reason: e.message
  rescue Exception => e # also NoMethodError, NotImplementedError, ...
    LOCK.synchronize { warn "== #{name}\n#{e.full_message highlight: false}" }
    status = " (HTTP #{e.status_code})" if e.respond_to?(:status_code) && e.status_code
    result.update status: "fail", reason: "#{e.class}#{status}: #{e.message}".scrub
  end
  result[:ms] = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - start) * 1000).round 1
  emit :matrix, result
end

def run_all
  queue = Queue.new FEATURES
  queue.close
  Array.new(8) { Thread.new { while (f = queue.pop) do run_feature f end } }.each(&:join)
end

def surface(*modules)
  modules.each do |m|
    names = m.public_instance_methods.select { |n| m.instance_method(n).owner == m } # without the Array methods of lists
    names |= m.singleton_methods(false) unless m.is_a? Class
    names.each { |n| emit :surface, "#{m.name.delete_prefix 'Google::Cloud::Storage::'}.#{n}" }
  end
end

def raises(*kinds)
  yield
rescue *kinds => e
  e
else
  raise "expected #{kinds.join ' or '}, nothing was raised"
end

def eq(got, want) = got == want || raise("got #{got.inspect[0, 500]}, want #{want.inspect[0, 500]}")
def ok(value, what = "condition") = value || raise("#{what}: got #{value.inspect}")
