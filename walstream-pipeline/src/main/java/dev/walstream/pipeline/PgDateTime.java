package dev.walstream.pipeline;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads PostgreSQL's ISO output of {@code date}, {@code timestamp} and {@code timestamptz} and
 * writes it as ISO-8601.
 *
 * <p>pgjdbc always connects with {@code DateStyle=ISO}, so the server sends {@code 2026-11-24},
 * {@code 2026-11-24 13:06:27.341039} and {@code 2026-11-24 13:06:27.341039-06}. The offset of a
 * {@code timestamptz} is the session's time zone (the JVM's, for pgjdbc), with minutes and seconds
 * only when they are not zero, as in {@code +05:30} or the historical {@code -06:36:36}. Years
 * before 1 are written {@code 0044-03-15 BC}; ISO-8601 counts them with a year 0 ({@code -0043}).
 */
final class PgDateTime {

    private static final String DATE = "(\\d{4,9})-(\\d{2})-(\\d{2})";
    private static final String TIME = "(\\d{2}):(\\d{2}):(\\d{2})(?:\\.(\\d{1,6}))?";
    private static final String OFFSET = "([+-])(\\d{2})(?::(\\d{2}))?(?::(\\d{2}))?";
    private static final String ERA = "( BC)?";

    private static final Pattern DATE_TEXT = Pattern.compile(DATE + ERA);
    private static final Pattern TIMESTAMP_TEXT = Pattern.compile(DATE + " " + TIME + ERA);
    private static final Pattern TIMESTAMPTZ_TEXT = Pattern.compile(DATE + " " + TIME + OFFSET + ERA);

    private static final int NANO_DIGITS = 9;

    private PgDateTime() {}

    /** {@code 2026-11-24} as {@code 2026-11-24}. */
    static String date(String text) {
        Matcher match = match(DATE_TEXT, text, "date");
        return DateTimeFormatter.ISO_LOCAL_DATE.format(date(match, 4));
    }

    /** {@code 2026-11-24 13:06:27.5} as {@code 2026-11-24T13:06:27.5}. */
    static String timestamp(String text) {
        Matcher match = match(TIMESTAMP_TEXT, text, "timestamp");
        return DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(dateTime(match, 8));
    }

    /** {@code 2026-11-24 13:06:27.5-06} as the UTC instant {@code 2026-11-24T19:06:27.500Z}. */
    static String timestampWithTimeZone(String text) {
        Matcher match = match(TIMESTAMPTZ_TEXT, text, "timestamptz");
        LocalDateTime local = dateTime(match, 12);
        int sign = match.group(8).equals("-") ? -1 : 1;
        try {
            ZoneOffset offset = ZoneOffset.ofHoursMinutesSeconds(
                    sign * Integer.parseInt(match.group(9)),
                    sign * optionalInt(match.group(10)),
                    sign * optionalInt(match.group(11)));
            return DateTimeFormatter.ISO_INSTANT.format(local.toInstant(offset));
        } catch (DateTimeException e) {
            throw invalid("timestamptz", text);
        }
    }

    private static Matcher match(Pattern pattern, String text, String type) {
        Matcher match = pattern.matcher(text);
        if (!match.matches()) {
            throw invalid(type, text);
        }
        return match;
    }

    private static LocalDateTime dateTime(Matcher match, int eraGroup) {
        LocalDate date = date(match, eraGroup);
        try {
            LocalTime time = LocalTime.of(
                    Integer.parseInt(match.group(4)),
                    Integer.parseInt(match.group(5)),
                    Integer.parseInt(match.group(6)),
                    nanos(match.group(7)));
            return LocalDateTime.of(date, time);
        } catch (DateTimeException e) {
            throw invalid("time", match.group());
        }
    }

    private static LocalDate date(Matcher match, int eraGroup) {
        int yearOfEra = Integer.parseInt(match.group(1));
        // 1 BC is year 0, 2 BC is year -1, and so on.
        int year = match.group(eraGroup) != null ? 1 - yearOfEra : yearOfEra;
        try {
            return LocalDate.of(year, Integer.parseInt(match.group(2)), Integer.parseInt(match.group(3)));
        } catch (DateTimeException e) {
            throw invalid("date", match.group());
        }
    }

    // ".5" is 500 000 000 nanoseconds.
    private static int nanos(String fraction) {
        if (fraction == null) {
            return 0;
        }
        int nanos = Integer.parseInt(fraction);
        for (int digits = fraction.length(); digits < NANO_DIGITS; digits++) {
            nanos *= 10;
        }
        return nanos;
    }

    private static int optionalInt(String digits) {
        return digits == null ? 0 : Integer.parseInt(digits);
    }

    // The text is row data, so the message names the type and the length but not the value.
    private static IllegalArgumentException invalid(String type, String text) {
        return new IllegalArgumentException("Unexpected " + type + " format (" + text.length()
                + " characters); is DateStyle ISO?");
    }
}
