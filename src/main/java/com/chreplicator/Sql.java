package com.chreplicator;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Small helpers for writing and reading ClickHouse SQL. */
final class Sql {

    private Sql() {
    }

    static String id(String name) {
        return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }

    static String string(String value) {
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    static String and(List<String> conditions) {
        return conditions.isEmpty() ? "1" : String.join(" AND ", conditions);
    }

    /** Splits one line of ClickHouse's TabSeparated format; \N becomes null. */
    static String[] parseTabSeparated(String line) {
        String[] fields = line.split("\t", -1);
        for (int i = 0; i < fields.length; i++) {
            fields[i] = fields[i].equals("\\N") ? null : unescape(fields[i]);
        }
        return fields;
    }

    private static String unescape(String field) {
        if (field.indexOf('\\') < 0) {
            return field;
        }
        StringBuilder text = new StringBuilder(field.length());
        for (int i = 0; i < field.length(); i++) {
            char c = field.charAt(i);
            if (c != '\\' || i + 1 == field.length()) {
                text.append(c);
                continue;
            }
            char escaped = field.charAt(++i);
            text.append(switch (escaped) {
                case 'n' -> '\n';
                case 't' -> '\t';
                case 'r' -> '\r';
                case 'b' -> '\b';
                case 'f' -> '\f';
                case '0' -> '\0';
                default -> escaped;
            });
        }
        return text.toString();
    }

    /** Splits an expression list on its top-level commas. */
    static List<String> splitList(String list) {
        List<String> items = new ArrayList<>();
        Scanner scanner = new Scanner(list);
        int start = 0;
        while (scanner.next()) {
            if (scanner.depth == 0 && scanner.current() == ',') {
                items.add(list.substring(start, scanner.position).strip());
                start = scanner.position + 1;
            }
        }
        if (!list.isBlank()) {
            items.add(list.substring(start).strip());
        }
        return items;
    }

    /** Position of the first of these upper-case keywords outside brackets and quotes, or -1. */
    static int findKeyword(String sql, Set<String> keywords) {
        Scanner scanner = new Scanner(sql);
        while (scanner.next()) {
            if (scanner.depth == 0 && scanner.atWordStart() && keywords.contains(scanner.word())) {
                return scanner.position;
            }
        }
        return -1;
    }

    /** Walks over SQL text, skipping quoted parts and keeping track of brackets. */
    private static final class Scanner {
        private final String sql;
        private int position = -1;
        private int depth;

        Scanner(String sql) {
            this.sql = sql;
        }

        char current() {
            return sql.charAt(position);
        }

        boolean next() {
            position++;
            while (position < sql.length() && "'`\"".indexOf(current()) >= 0) {
                skipQuoted();
            }
            if (position >= sql.length()) {
                return false;
            }
            if (current() == '(' || current() == '[') {
                depth++;
            } else if (current() == ')' || current() == ']') {
                depth--;
            }
            return true;
        }

        private void skipQuoted() {
            char quote = current();
            position++;
            while (position < sql.length() && current() != quote) {
                position += current() == '\\' ? 2 : 1;
            }
            position++;
        }

        boolean atWordStart() {
            return Character.isLetter(current()) && (position == 0 || !isWordPart(sql.charAt(position - 1)));
        }

        String word() {
            int end = position;
            while (end < sql.length() && isWordPart(sql.charAt(end))) {
                end++;
            }
            return sql.substring(position, end);
        }

        private static boolean isWordPart(char c) {
            return Character.isLetterOrDigit(c) || c == '_';
        }
    }
}
