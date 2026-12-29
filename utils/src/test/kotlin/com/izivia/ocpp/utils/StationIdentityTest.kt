package com.izivia.ocpp.utils

import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import strikt.api.expectThat
import strikt.assertions.isEqualTo
import strikt.assertions.isFalse
import strikt.assertions.isTrue

class StationIdentityTest {

    @ParameterizedTest
    @ValueSource(strings = ["CS\r01", "CS\n01", "CS\u000001", "CS\u007F01", "CS\u008501", "CS\u202801", "CS\u202901"])
    fun `should flag an identity holding a control character or a line separator`(identity: String) {
        expectThat(identity.hasForbiddenIdentityCharacter()).isTrue()
    }

    @ParameterizedTest
    // U+061C, U+200E, U+200F, U+202A, U+202E, U+2066 and U+2069
    @ValueSource(
        strings = [
            "CS\u061C01", "CS\u200E01", "CS\u200F01", "CS\u202A01", "CS\u202E01", "CS\u206601", "CS\u206901"
        ]
    )
    fun `should flag an identity holding a bidirectional control`(identity: String) {
        expectThat(identity.hasForbiddenIdentityCharacter()).isTrue()
    }

    @ParameterizedTest
    // U+200B (zero width space), U+2060 (word joiner), U+FEFF (BOM), then two pairs: U+E0001 (language tag) and
    // U+E0041 (tag latin capital letter a)
    @ValueSource(
        strings = ["CS\u200B01", "CS\u206001", "CS\uFEFF01", "CS\uDB40\uDC0101", "CS\uDB40\uDC4101"]
    )
    fun `should flag an identity holding an invisible character used for spoofing`(identity: String) {
        expectThat(identity.hasForbiddenIdentityCharacter()).isTrue()
    }

    @ParameterizedTest
    // U+200C (zero width non-joiner), U+200D (zero width joiner), U+00AD (soft hyphen), U+0600 (a visible one)
    @ValueSource(strings = ["CS\u200C01", "CS\u200D01", "CS\u00AD01", "CS\u060001"])
    fun `should accept a format character that OCPP 1x identities may need, still escaped in logs`(identity: String) {
        expectThat(identity.hasForbiddenIdentityCharacter()).isFalse()
        expectThat(identity.escapedForLog()).isEqualTo("CS\\u%04x01".format(identity[2].code))
    }

    @ParameterizedTest
    // U+1F600 is a supplementary character that is not a format character
    @ValueSource(strings = ["CS01", "RDAM 123", "a:b|c@d.e", "CS\uD83D\uDE0001", ""])
    fun `should not flag an identity of printable characters`(identity: String) {
        expectThat(identity.hasForbiddenIdentityCharacter()).isFalse()
    }
}
