require "minitest/autorun"
require "temperature_rows"

class TemperatureRowsTest < Minitest::Test
  def test_converts_tenths_and_keeps_missing_values_nil
    entry = { "bucket" => "2026-01-01 00:00:00+01", "huiskamer" => "195", "tuinkamer" => nil,
              "zolder" => "-5", "slaapkamer" => "0" }

    assert_equal({ timestamp: "2026-01-01 00:00:00+01", huiskamer: 19.5, tuinkamer: nil,
                   zolder: -0.5, slaapkamer: 0.0 }, temperature_row(entry))
  end
end
