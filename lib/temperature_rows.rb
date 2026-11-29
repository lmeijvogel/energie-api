ROOMS = %w[huiskamer tuinkamer zolder slaapkamer].freeze

# Database values are tenths of a degree. A room without readings stays nil, so
# that the graphs show a gap instead of 0 °C.
def temperature_row(entry)
  ROOMS.each_with_object({ timestamp: entry["bucket"] }) do |room, row|
    row[room.to_sym] = entry[room] && entry[room].to_f / 10
  end
end
