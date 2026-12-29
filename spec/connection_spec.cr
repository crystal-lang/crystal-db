require "./spec_helper"

describe DB::Connection do
  it "raises on #driver_name if the driver doesn't override it" do
    with_dummy_connection do |cnn|
      cnn.driver_name.should eq "dummy"
    end
  end

  it "returns nil for #server_name if the driver doesn't override it" do
    with_dummy_connection do |cnn|
      cnn.server_name.should be_nil
    end
  end

  it "returns nil for #server_version if the driver doesn't override it" do
    with_dummy_connection do |cnn|
      cnn.server_version.should be_nil
    end
  end

  describe DB::Connection::Options do
    it "uses each option's own default when params are absent" do
      default = DB::Connection::Options.new(prepared_statements: false, prepared_statements_cache: true)
      options = DB::Connection::Options.from_http_params(HTTP::Params.new, default)
      options.prepared_statements.should be_false
      options.prepared_statements_cache.should be_true
    end
  end
end
