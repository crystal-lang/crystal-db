require "./spec_helper"

private class ModelWithEpochConverter
  include DB::Serializable

  @[DB::Field(converter: Time::EpochConverter)]
  property c0 : Time

  property c1 : String
end

private class ModelWithEpochMillisConverter
  include DB::Serializable

  @[DB::Field(converter: Time::EpochMillisConverter)]
  property c0 : Time
end

describe Time::EpochConverter do
  it "converts a Unix timestamp" do
    with_dummy do |db|
      db.query("1735689600") do |rs|
        rs.move_next.should be_true
        Time::EpochConverter.from_rs(rs).should eq(Time.utc(2025, 1, 1))
      end
    end
  end

  it "converts the Unix epoch" do
    with_dummy do |db|
      db.query("0") do |rs|
        rs.move_next.should be_true
        Time::EpochConverter.from_rs(rs).should eq(Time.utc(1970, 1, 1))
      end
    end
  end

  it "converts negative timestamps" do
    with_dummy do |db|
      db.query("-1") do |rs|
        rs.move_next.should be_true
        Time::EpochConverter.from_rs(rs).should eq(Time.utc(1969, 12, 31, 23, 59, 59))
      end
    end
  end

  it "converts timestamps exceeding Int32::MAX" do
    with_dummy do |db|
      db.query("2208988800") do |rs|
        rs.move_next.should be_true
        Time::EpochConverter.from_rs(rs).should eq(Time.utc(2040, 1, 1))
      end
    end
  end

  it "consumes exactly one column" do
    with_dummy do |db|
      db.query("0,foo") do |rs|
        rs.move_next.should be_true
        Time::EpochConverter.from_rs(rs).should eq(Time.utc(1970, 1, 1))
        rs.read(String).should eq("foo")
      end
    end
  end

  it "works with DB::Serializable" do
    with_dummy do |db|
      obj = db.query_one("1735689600,foo", as: ModelWithEpochConverter)

      obj.c0.should eq(Time.utc(2025, 1, 1))
      obj.c1.should eq("foo")
    end
  end
end

describe Time::EpochMillisConverter do
  it "converts a millisecond timestamp" do
    with_dummy do |db|
      db.query("1735689600123") do |rs|
        rs.move_next.should be_true

        time = Time::EpochMillisConverter.from_rs(rs)
        time.to_unix_ms.should eq(1735689600123_i64)
        time.nanosecond.should eq(123_000_000)
      end
    end
  end

  it "converts negative millisecond timestamps" do
    with_dummy do |db|
      db.query("-1") do |rs|
        rs.move_next.should be_true
        Time::EpochMillisConverter.from_rs(rs).to_unix_ms.should eq(-1)
      end
    end
  end

  it "works with DB::Serializable" do
    with_dummy do |db|
      obj = db.query_one("1735689600123", as: ModelWithEpochMillisConverter)

      obj.c0.to_unix_ms.should eq(1735689600123_i64)
    end
  end
end
