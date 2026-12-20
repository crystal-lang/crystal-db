module Time::EpochConverter
  def self.from_rs(rs : DB::ResultSet) : Time
    Time.unix(rs.read(Int32 | Int64))
  end
end

module Time::EpochMillisConverter
  def self.from_rs(rs : DB::ResultSet) : Time
    Time.unix_ms(rs.read(Int32 | Int64))
  end
end
