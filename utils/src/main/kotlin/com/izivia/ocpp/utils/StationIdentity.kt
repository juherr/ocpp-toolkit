package com.izivia.ocpp.utils

/**
 * Whether this charging station identity holds a character that the toolkit refuses in an identity:
 * - an ISO control character (C0, DEL, C1) or a Unicode line or paragraph separator (U+2028, U+2029);
 * - a bidirectional control, such as U+202E, which reorders the text around it;
 * - an invisible character that makes two different identities look the same, such as U+200B, U+2060, U+FEFF or a
 *   tag character (U+E0001, U+E0020 to U+E007F).
 *
 * The other Unicode format characters (category Cf) are accepted, among them U+200C (zero width non-joiner), U+200D
 * (zero width joiner) and U+00AD (soft hyphen): some scripts and emoji sequences need them. [escapedForLog] still
 * escapes them in a log line.
 *
 * OCPP 2.0.1 and 2.1 type the identity as `identifierString` (Part 4 §3.1.1), whose character set (Part 2 §2.1.4)
 * excludes all of them. OCPP 1.x states no character set, so the toolkit refuses only the characters above.
 */
fun String.hasForbiddenIdentityCharacter(): Boolean =
    codePoints().anyMatch(::isForbiddenInIdentity)

private fun isForbiddenInIdentity(codePoint: Int): Boolean =
    Character.isISOControl(codePoint) ||
        codePoint == 0x2028 ||
        codePoint == 0x2029 ||
        SPOOFING_CHARACTERS.any { codePoint in it }

private val SPOOFING_CHARACTERS: List<IntRange> = listOf(
    // bidirectional controls: Arabic letter mark, marks, embeddings and overrides, isolates
    0x061C..0x061C,
    0x200E..0x200F,
    0x202A..0x202E,
    0x2066..0x2069,
    // invisible: Mongolian vowel separator, zero width space, word joiner and invisible operators, deprecated format
    // characters, byte order mark, interlinear annotations, shorthand and musical format controls, tags
    0x180E..0x180E,
    0x200B..0x200B,
    0x2060..0x2064,
    0x206A..0x206F,
    0xFEFF..0xFEFF,
    0xFFF9..0xFFFB,
    0x1BCA0..0x1BCA3,
    0x1D173..0x1D17A,
    0xE0001..0xE0001,
    0xE0020..0xE007F
)
