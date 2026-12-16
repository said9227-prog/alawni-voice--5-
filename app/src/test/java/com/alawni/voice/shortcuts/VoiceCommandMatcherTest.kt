package com.alawni.voice.shortcuts

import com.alawni.voice.database.VoiceShortcutEntity
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Test

class VoiceCommandMatcherTest {

  private val shortcuts = listOf(
    VoiceShortcutEntity(
      id = 1L,
      phrase = "camera",
      targetPackageName = "com.android.camera",
      targetAppName = "Camera",
      createdAtMillis = 1000L,
    ),
    VoiceShortcutEntity(
      id = 2L,
      phrase = "open WhatsApp",
      targetPackageName = "com.whatsapp",
      targetAppName = "WhatsApp",
      createdAtMillis = 1001L,
    ),
    VoiceShortcutEntity(
      id = 3L,
      phrase = "الكاميرا",
      targetPackageName = "com.android.camera",
      targetAppName = "Camera",
      createdAtMillis = 1002L,
    ),
  )

  @Test
  fun `exact spoken phrase matches shortcut`() {
    val result = VoiceCommandMatcher.match("camera", shortcuts)
    assertNotNull(result)
    assertEquals("com.android.camera", result!!.shortcut.targetPackageName)
    assertEquals(1.0, result.score, 0.001)
  }

  @Test
  fun `open prefix matches both prefixed and bare shortcut phrases`() {
    val camResult = VoiceCommandMatcher.match("Please open camera", shortcuts)
    assertNotNull(camResult)
    assertEquals("com.android.camera", camResult!!.shortcut.targetPackageName)

    val waResult = VoiceCommandMatcher.match("WhatsApp", shortcuts)
    assertNotNull(waResult)
    assertEquals("com.whatsapp", waResult!!.shortcut.targetPackageName)
  }

  @Test
  fun `spacing and punctuation variations in ASR output still match`() {
    val result = VoiceCommandMatcher.match("open whats app!", shortcuts)
    assertNotNull(result)
    assertEquals("com.whatsapp", result!!.shortcut.targetPackageName)
  }

  @Test
  fun `minor pronunciation or ASR typo matches via fuzzy tolerance`() {
    val result = VoiceCommandMatcher.match("camra", shortcuts)
    assertNotNull(result)
    assertEquals("com.android.camera", result!!.shortcut.targetPackageName)
  }

  @Test
  fun `arabic command prefix strips cleanly`() {
    val result = VoiceCommandMatcher.match("افتح الكاميرا", shortcuts)
    assertNotNull(result)
    assertEquals(3L, result!!.shortcut.id)
  }

  @Test
  fun `case differences between camera and CAMERA match identically`() {
    val uppercaseSavedShortcuts = listOf(
      VoiceShortcutEntity(
        id = 10L,
        phrase = "CAMERA, CAM, CA",
        targetPackageName = "com.android.camera",
        targetAppName = "Camera",
        createdAtMillis = 1005L,
      )
    )
    val lowerMatch = VoiceCommandMatcher.match("camera", uppercaseSavedShortcuts)
    assertNotNull(lowerMatch)
    assertEquals(1.0, lowerMatch!!.score, 0.001)

    val upperMatch = VoiceCommandMatcher.match("CAMERA.", shortcuts)
    assertNotNull(upperMatch)
    assertEquals("com.android.camera", upperMatch!!.shortcut.targetPackageName)
    assertEquals(1.0, upperMatch.score, 0.001)

    val closeMatch = VoiceCommandMatcher.match("Close CAMERA", shortcuts)
    assertNotNull(closeMatch)
    assertEquals(true, closeMatch!!.isCloseCommand)
    assertEquals("com.android.camera", closeMatch.shortcut.targetPackageName)
  }

  @Test
  fun `unrelated spoken words return null`() {
    val result = VoiceCommandMatcher.match("the weather is nice today", shortcuts)
    assertNull(result)
  }
}
