const DAY = 24 * 60;

/** Minute of the day in UTC as "HH:MM" of this device, with the offset that is valid today. */
export function localTime(minuteOfDay: number, now = new Date()) {
  const minute = (minuteOfDay - now.getTimezoneOffset() + 2 * DAY) % DAY;
  return `${String(Math.floor(minute / 60)).padStart(2, "0")}:${String(minute % 60).padStart(2, "0")}`;
}

export function minuteOfDayUTC(time: string, now = new Date()) {
  const [hours, minutes] = time.split(":").map(Number);
  return (hours * 60 + minutes + now.getTimezoneOffset() + 2 * DAY) % DAY;
}
