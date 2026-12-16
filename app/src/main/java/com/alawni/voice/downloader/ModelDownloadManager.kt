package com.alawni.voice.downloader

import android.content.ContentValues
import android.content.Context
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.provider.OpenableColumns
import com.alawni.voice.models.EngineType
import com.alawni.voice.models.InstalledModelManifest
import com.alawni.voice.models.ModelCatalogRepository
import com.alawni.voice.models.ModelDownloadState
import com.alawni.voice.models.SpeechModelSpec
import com.alawni.voice.models.VadDependencySpec
import com.alawni.voice.utils.CryptoUtils
import java.io.BufferedInputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.zip.ZipInputStream
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.OkHttpClient
import okhttp3.Request
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream

class ModelDownloadManager(
  private val catalogRepository: ModelCatalogRepository,
  private val httpClient: OkHttpClient = defaultHttpClient(),
  private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) {
  private val scope = CoroutineScope(SupervisorJob() + ioDispatcher)
  private val activeJobs = ConcurrentHashMap<String, Job>()
  private val pausedIds = ConcurrentHashMap.newKeySet<String>()

  private val _states = MutableStateFlow<Map<String, ModelDownloadState>>(emptyMap())
  val states: StateFlow<Map<String, ModelDownloadState>> = _states.asStateFlow()

  init {
    refreshAllStates()
  }

  fun refreshAllStates() {
    val catalog = catalogRepository.loadCatalog()
    val updated = LinkedHashMap<String, ModelDownloadState>()
    for (spec in catalog.models) {
      val current = _states.value[spec.id]
      if (current is ModelDownloadState.Downloading || current is ModelDownloadState.Verifying) {
        updated[spec.id] = current
        continue
      }
      updated[spec.id] = computeDiskState(spec, catalog.vadDependency)
    }
    _states.value = updated
  }

  private fun computeDiskState(
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
  ): ModelDownloadState {
    val verification = catalogRepository.resolveAndVerifyModel(
      spec = spec,
      vadSpec = vadSpec,
      verifyChecksums = false,
    )
    if (verification.isSuccess) {
      val manifest = catalogRepository.loadManifest(spec.id)
      return ModelDownloadState.Installed(
        verifiedSha256 = manifest?.archiveSha256.orEmpty(),
        totalSizeOnDiskBytes = catalogRepository.calculateInstallDiskSize(spec.id),
      )
    }
    val partialBytes = computePartialDownloadedBytes(spec)
    if (partialBytes > 0L) {
      return ModelDownloadState.Paused(
        downloadedBytes = partialBytes,
        totalBytes = spec.downloadSizeBytes,
      )
    }
    return ModelDownloadState.NotInstalled
  }

  private fun computePartialDownloadedBytes(spec: SpeechModelSpec): Long {
    return if (spec.isMultiFilePackage()) {
      val dir = File(catalogRepository.getDownloadsTempDir(), spec.id)
      if (!dir.exists()) return 0L
      spec.files.sumOf { fileSpec ->
        val completed = File(dir, fileSpec.fileName)
        val part = File(dir, "${fileSpec.fileName}.part")
        when {
          completed.exists() -> completed.length()
          part.exists() -> part.length()
          else -> 0L
        }
      }
    } else {
      val partFile = getPartFile(spec.id)
      if (partFile.exists()) partFile.length() else 0L
    }
  }

  fun startOrResumeDownload(modelId: String) {
    val catalog = catalogRepository.loadCatalog()
    val spec = catalog.models.firstOrNull { it.id == modelId } ?: return
    if (activeJobs[modelId]?.isActive == true) return

    pausedIds.remove(modelId)
    val job = scope.launch {
      downloadInternal(spec, catalog.vadDependency)
    }
    activeJobs[modelId] = job
  }

  fun pauseDownload(modelId: String) {
    pausedIds.add(modelId)
    activeJobs.remove(modelId)?.cancel()
    val spec = catalogRepository.getModelById(modelId)
    val downloaded = if (spec != null) computePartialDownloadedBytes(spec) else {
      val partFile = getPartFile(modelId)
      if (partFile.exists()) partFile.length() else 0L
    }
    val total = spec?.downloadSizeBytes ?: 0L
    updateState(modelId, ModelDownloadState.Paused(downloaded, total))
  }

  fun deleteModel(modelId: String) {
    pausedIds.remove(modelId)
    activeJobs.remove(modelId)?.cancel()
    catalogRepository.deleteModel(modelId)
    updateState(modelId, ModelDownloadState.NotInstalled)
  }

  fun redownloadModel(modelId: String) {
    deleteModel(modelId)
    startOrResumeDownload(modelId)
  }

  /**
   * Synchronous/suspend entry point used both by UI coroutines and deterministic unit tests.
   */
  suspend fun downloadAndVerifyBlocking(
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
    maxRetries: Int = 3,
  ): Result<Unit> = withContext(ioDispatcher) {
    try {
      downloadInternal(spec, vadSpec, maxRetries)
      val finalState = _states.value[spec.id]
      if (finalState is ModelDownloadState.Installed) {
        Result.success(Unit)
      } else {
        val reason = (finalState as? ModelDownloadState.Failed)?.reasonAr ?: "فشل تنزيل الحزمة"
        Result.failure(IllegalStateException(reason))
      }
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      Result.failure(e)
    }
  }

  private suspend fun downloadInternal(
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
    maxRetries: Int = 3,
  ) {
    try {
      // Step 1: Ensure Silero VAD dependency is downloaded if required
      if (spec.requiresVad) {
        val vadFile = catalogRepository.getVadFile(vadSpec)
        val vadNeedsDownload = !vadFile.exists() || vadFile.length() < 100_000L ||
          (!vadSpec.expectedSha256.isNullOrBlank() &&
            !CryptoUtils.sha256(vadFile).equals(vadSpec.expectedSha256, ignoreCase = true))

        if (vadNeedsDownload) {
          if (vadFile.exists()) vadFile.delete()
          updateState(
            spec.id,
            ModelDownloadState.Downloading(
              downloadedBytes = 0L,
              totalBytes = spec.downloadSizeBytes,
              bytesPerSecond = 0L,
              etaSeconds = null,
              statusTextAr = "جاري تنزيل كاشف الصوت Silero VAD...",
            ),
          )
          downloadSingleFileWithRetry(
            modelId = spec.id,
            url = vadSpec.downloadUrl,
            targetFile = vadFile,
            expectedTotalBytes = vadSpec.sizeBytes,
            expectedSha256 = vadSpec.expectedSha256,
            maxRetries = maxRetries,
            isAuxiliary = true,
            baseDownloadedBytes = 0L,
            mainTotalBytes = spec.downloadSizeBytes,
            statusPrefix = "جاري تنزيل Silero VAD...",
          )
        }
      }

      if (spec.isMultiFilePackage()) {
        downloadMultiFilePackage(spec, vadSpec, maxRetries)
      } else {
        downloadTarBz2ArchivePackage(spec, vadSpec, maxRetries)
      }
    } catch (e: CancellationException) {
      if (pausedIds.contains(spec.id)) {
        updateState(
          spec.id,
          ModelDownloadState.Paused(
            downloadedBytes = computePartialDownloadedBytes(spec),
            totalBytes = spec.downloadSizeBytes,
          ),
        )
      }
      throw e
    } catch (e: Exception) {
      val partial = computePartialDownloadedBytes(spec)
      updateState(
        spec.id,
        ModelDownloadState.Failed(
          reasonAr = e.message ?: "تعذر إكمال التنزيل، تحقق من الاتصال.",
          canResume = partial > 0L,
        ),
      )
    } finally {
      activeJobs.remove(spec.id)
    }
  }

  private suspend fun downloadMultiFilePackage(
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
    maxRetries: Int,
  ) {
    val stagingDownloadDir = catalogRepository.getMultiFileDownloadDir(spec.id)
    val totalPackageBytes = spec.files.sumOf { it.sizeBytes }.takeIf { it > 0L } ?: spec.downloadSizeBytes
    val fileHashes = LinkedHashMap<String, String>()
    var cumulativeCompleted = 0L

    for ((index, fileSpec) in spec.files.withIndex()) {
      val finalStagingFile = File(stagingDownloadDir, fileSpec.fileName)
      val partFile = File(stagingDownloadDir, "${fileSpec.fileName}.part")

      val alreadyDone = finalStagingFile.exists() &&
        finalStagingFile.length() == fileSpec.sizeBytes &&
        (fileSpec.expectedSha256.isNullOrBlank() ||
          CryptoUtils.sha256(finalStagingFile).equals(fileSpec.expectedSha256, ignoreCase = true))

      if (alreadyDone) {
        val hash = fileSpec.expectedSha256 ?: CryptoUtils.sha256(finalStagingFile)
        fileHashes[fileSpec.fileName] = hash
        cumulativeCompleted += finalStagingFile.length()
        continue
      }

      if (finalStagingFile.exists()) finalStagingFile.delete()

      val serverSha = downloadSingleFileWithRetry(
        modelId = spec.id,
        url = fileSpec.downloadUrl,
        targetFile = partFile,
        expectedTotalBytes = fileSpec.sizeBytes,
        expectedSha256 = fileSpec.expectedSha256,
        maxRetries = maxRetries,
        isAuxiliary = false,
        baseDownloadedBytes = cumulativeCompleted,
        mainTotalBytes = totalPackageBytes,
        statusPrefix = "تنزيل (${index + 1}/${spec.files.size}): ${fileSpec.fileName}",
      )

      val actualSha = CryptoUtils.sha256(partFile)
      val expectedSha = fileSpec.expectedSha256?.takeIf { it.isNotBlank() } ?: serverSha
      if (expectedSha != null && !actualSha.equals(expectedSha, ignoreCase = true)) {
        partFile.delete()
        updateState(
          spec.id,
          ModelDownloadState.Failed(
            reasonAr = "فشل التحقق من SHA-256 للملف ${fileSpec.fileName}",
            canResume = false,
          ),
        )
        return
      }

      if (!partFile.renameTo(finalStagingFile)) {
        partFile.copyTo(finalStagingFile, overwrite = true)
        partFile.delete()
      }
      fileHashes[fileSpec.fileName] = actualSha
      cumulativeCompleted += finalStagingFile.length()
    }

    updateState(spec.id, ModelDownloadState.Verifying("جاري تجميع والتحقق من ملفات النموذج..."))

    val installDir = catalogRepository.getModelInstallDir(spec.id)
    if (installDir.exists()) installDir.deleteRecursively()
    val modelSubDir = File(installDir, spec.extractedDirName).apply { mkdirs() }

    val fileChecksums = LinkedHashMap<String, String>()
    val fileSizes = LinkedHashMap<String, Long>()
    for (fileSpec in spec.files) {
      val src = File(stagingDownloadDir, fileSpec.fileName)
      val dst = File(modelSubDir, fileSpec.fileName)
      if (!src.renameTo(dst)) {
        src.copyTo(dst, overwrite = true)
        src.delete()
      }
      val rel = dst.relativeTo(installDir).path.replace('\\', '/')
      fileSizes[rel] = dst.length()
      fileChecksums[rel] = fileHashes[fileSpec.fileName] ?: CryptoUtils.sha256(dst)
    }
    stagingDownloadDir.deleteRecursively()

    val compositeSha = CryptoUtils.sha256(
      fileChecksums.entries.sortedBy { it.key }.joinToString("|") { "${it.key}:${it.value}" }.toByteArray(),
    )

    val manifest = InstalledModelManifest(
      modelId = spec.id,
      archiveSha256 = compositeSha,
      fileChecksums = fileChecksums,
      fileSizes = fileSizes,
      installedAtMillis = System.currentTimeMillis(),
    )
    catalogRepository.saveManifest(manifest)

    val verifyResult = catalogRepository.resolveAndVerifyModel(
      spec = spec,
      vadSpec = vadSpec,
      verifyChecksums = true,
    )
    if (verifyResult.isFailure) {
      catalogRepository.deleteModel(spec.id)
      updateState(
        spec.id,
        ModelDownloadState.Failed(
          reasonAr = verifyResult.exceptionOrNull()?.message ?: "ملفات النموذج غير مكتملة",
          canResume = false,
        ),
      )
      return
    }

    val totalDisk = catalogRepository.calculateInstallDiskSize(spec.id)
    updateState(
      spec.id,
      ModelDownloadState.Installed(
        verifiedSha256 = compositeSha,
        totalSizeOnDiskBytes = totalDisk,
      ),
    )
  }

  private suspend fun downloadTarBz2ArchivePackage(
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
    maxRetries: Int,
  ) {
    val partFile = getPartFile(spec.id)
    val serverShaHeader = downloadSingleFileWithRetry(
      modelId = spec.id,
      url = spec.downloadUrl,
      targetFile = partFile,
      expectedTotalBytes = spec.downloadSizeBytes,
      expectedSha256 = spec.expectedSha256,
      maxRetries = maxRetries,
      isAuxiliary = false,
      baseDownloadedBytes = 0L,
      mainTotalBytes = spec.downloadSizeBytes,
      statusPrefix = "جاري التنزيل...",
    )

    updateState(spec.id, ModelDownloadState.Verifying("جاري التحقق من بصمة SHA-256..."))
    val archiveSha256 = CryptoUtils.sha256(partFile)
    val expectedArchiveSha = spec.expectedSha256?.takeIf { it.isNotBlank() }
      ?: serverShaHeader?.takeIf { it.length == 64 && it.all { c -> c in '0'..'9' || c in 'a'..'f' || c in 'A'..'F' } }
    if (expectedArchiveSha != null && !archiveSha256.equals(expectedArchiveSha, ignoreCase = true)) {
      partFile.delete()
      updateState(
        spec.id,
        ModelDownloadState.Failed(
          reasonAr = "فشل التحقق من SHA-256: الملف تالف أو غير متطابق.",
          canResume = false,
        ),
      )
      return
    }

    updateState(spec.id, ModelDownloadState.Verifying("جاري فك ضغط ملفات النموذج..."))
    val stagingDir = File(catalogRepository.getDownloadsTempDir(), "${spec.id}_staging")
    if (stagingDir.exists()) stagingDir.deleteRecursively()
    stagingDir.mkdirs()

    TarBz2Extractor.extract(partFile, stagingDir)

    val installDir = catalogRepository.getModelInstallDir(spec.id)
    if (installDir.exists()) installDir.deleteRecursively()
    if (!stagingDir.renameTo(installDir)) {
      stagingDir.copyRecursively(installDir, overwrite = true)
      stagingDir.deleteRecursively()
    }

    updateState(spec.id, ModelDownloadState.Verifying("جاري فحص اكتمال ملفات ONNX..."))
    val fileChecksums = LinkedHashMap<String, String>()
    val fileSizes = LinkedHashMap<String, Long>()
    installDir.walkTopDown().filter { it.isFile }.forEach { file ->
      val rel = file.relativeTo(installDir).path.replace('\\', '/')
      fileSizes[rel] = file.length()
      if (file.name.endsWith(".onnx") ||
        file.name.endsWith(".ort") ||
        file.name.endsWith("tokens.txt") ||
        file.name == "bpe.model"
      ) {
        fileChecksums[rel] = CryptoUtils.sha256(file)
      }
    }

    val manifest = InstalledModelManifest(
      modelId = spec.id,
      archiveSha256 = archiveSha256,
      fileChecksums = fileChecksums,
      fileSizes = fileSizes,
      installedAtMillis = System.currentTimeMillis(),
    )
    catalogRepository.saveManifest(manifest)

    val verifyResult = catalogRepository.resolveAndVerifyModel(
      spec = spec,
      vadSpec = vadSpec,
      verifyChecksums = true,
    )
    if (verifyResult.isFailure) {
      catalogRepository.deleteModel(spec.id)
      updateState(
        spec.id,
        ModelDownloadState.Failed(
          reasonAr = verifyResult.exceptionOrNull()?.message ?: "ملفات النموذج غير مكتملة",
          canResume = false,
        ),
      )
      return
    }

    partFile.delete()
    val totalDisk = catalogRepository.calculateInstallDiskSize(spec.id)
    updateState(
      spec.id,
      ModelDownloadState.Installed(
        verifiedSha256 = archiveSha256,
        totalSizeOnDiskBytes = totalDisk,
      ),
    )
  }

  private suspend fun downloadSingleFileWithRetry(
    modelId: String,
    url: String,
    targetFile: File,
    expectedTotalBytes: Long,
    expectedSha256: String?,
    maxRetries: Int,
    isAuxiliary: Boolean,
    baseDownloadedBytes: Long,
    mainTotalBytes: Long,
    statusPrefix: String,
  ): String? {
    var attempt = 0
    var lastError: Exception? = null
    while (attempt <= maxRetries) {
      try {
        return performHttpDownload(
          modelId = modelId,
          url = url,
          targetFile = targetFile,
          fallbackTotalBytes = expectedTotalBytes,
          isAuxiliary = isAuxiliary,
          baseDownloadedBytes = baseDownloadedBytes,
          mainTotalBytes = mainTotalBytes,
          statusPrefix = statusPrefix,
        ).also {
          if (!expectedSha256.isNullOrBlank()) {
            val actual = CryptoUtils.sha256(targetFile)
            if (!actual.equals(expectedSha256, ignoreCase = true)) {
              targetFile.delete()
              throw IllegalStateException("فشل التحقق من SHA-256 للملف ${targetFile.name}")
            }
          }
        }
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        lastError = e
        attempt++
        if (attempt <= maxRetries && !pausedIds.contains(modelId)) {
          val backoffMs = (1000L shl (attempt - 1)).coerceAtMost(8000L)
          val partialHere = if (!isAuxiliary && targetFile.exists()) targetFile.length() else 0L
          updateState(
            modelId,
            ModelDownloadState.Downloading(
              downloadedBytes = baseDownloadedBytes + partialHere,
              totalBytes = mainTotalBytes,
              bytesPerSecond = 0L,
              etaSeconds = null,
              statusTextAr = "انقطع الاتصال، إعادة المحاولة ($attempt/$maxRetries)...",
            ),
          )
          delay(backoffMs)
        } else {
          break
        }
      }
    }
    throw lastError ?: IOException("فشل التنزيل بعد عدة محاولات")
  }

  private fun performHttpDownload(
    modelId: String,
    url: String,
    targetFile: File,
    fallbackTotalBytes: Long,
    isAuxiliary: Boolean,
    baseDownloadedBytes: Long,
    mainTotalBytes: Long,
    statusPrefix: String,
  ): String? {
    if (!url.startsWith("https://", ignoreCase = true) &&
      !url.startsWith("http://127.0.0.1") &&
      !url.startsWith("http://localhost")
    ) {
      throw SecurityException("يجب أن يكون رابط التنزيل عبر HTTPS فقط")
    }
    targetFile.parentFile?.mkdirs()
    val existingBytes = if (targetFile.exists()) targetFile.length() else 0L

    val requestBuilder = Request.Builder()
      .url(url)
      .header("User-Agent", "AlawniVoice-Android/1.0")
    if (existingBytes > 0L) {
      requestBuilder.header("Range", "bytes=$existingBytes-")
    }

    httpClient.newCall(requestBuilder.build()).execute().use { response ->
      if (response.code == 416 && existingBytes > 0L) {
        return extractShaHeader(response.header("ETag"), response.header("X-Linked-ETag"))
      }

      if (!response.isSuccessful && response.code != 206) {
        throw IOException("خطأ من الخادم: HTTP ${response.code}")
      }

      val isPartial = response.code == 206
      val append = isPartial && existingBytes > 0L
      val startingOffset = if (append) existingBytes else 0L
      val body = response.body ?: throw IOException("استجابة فارغة من الخادم")
      val contentLen = body.contentLength()
      val singleFileTotal = when {
        isPartial && contentLen > 0L -> startingOffset + contentLen
        contentLen > 0L -> contentLen
        else -> fallbackTotalBytes
      }
      val effectiveTotal = if (mainTotalBytes > 0L) mainTotalBytes else singleFileTotal

      val serverSha = extractShaHeader(response.header("ETag"), response.header("X-Linked-ETag"))

      FileOutputStream(targetFile, append).use { out ->
        body.byteStream().use { input ->
          val buffer = ByteArray(32 * 1024)
          var downloadedInFile = startingOffset
          val startTimeNs = System.nanoTime()
          var lastEmitNs = startTimeNs

          while (true) {
            if (pausedIds.contains(modelId)) {
              throw CancellationException("Paused by user")
            }
            val read = input.read(buffer)
            if (read == -1) break
            out.write(buffer, 0, read)
            downloadedInFile += read

            val nowNs = System.nanoTime()
            val elapsedMs = (nowNs - lastEmitNs) / 1_000_000L
            if (elapsedMs >= 200L) {
              val totalElapsedSec = ((nowNs - startTimeNs) / 1_000_000_000.0).coerceAtLeast(0.1)
              val sessionBytes = downloadedInFile - startingOffset
              val speed = (sessionBytes / totalElapsedSec).toLong().coerceAtLeast(1L)
              val cumulativeDownloaded = (baseDownloadedBytes + downloadedInFile).coerceAtMost(effectiveTotal)
              val remainingBytes = (effectiveTotal - cumulativeDownloaded).coerceAtLeast(0L)
              val eta = if (effectiveTotal > 0L && speed > 0L) remainingBytes / speed else null

              if (!isAuxiliary) {
                updateState(
                  modelId,
                  ModelDownloadState.Downloading(
                    downloadedBytes = cumulativeDownloaded,
                    totalBytes = effectiveTotal,
                    bytesPerSecond = speed,
                    etaSeconds = eta,
                    statusTextAr = statusPrefix,
                  ),
                )
              } else {
                updateState(
                  modelId,
                  ModelDownloadState.Downloading(
                    downloadedBytes = baseDownloadedBytes,
                    totalBytes = effectiveTotal,
                    bytesPerSecond = speed,
                    etaSeconds = null,
                    statusTextAr = statusPrefix,
                  ),
                )
              }
              lastEmitNs = nowNs
            }
          }
          out.flush()
        }
      }
      return serverSha
    }
  }

  private fun extractShaHeader(etag: String?, linkedEtag: String?): String? {
    val candidate = (linkedEtag ?: etag)?.trim()?.removeSurrounding("\"") ?: return null
    return candidate.takeIf {
      it.length == 64 && it.all { ch -> ch in '0'..'9' || ch in 'a'..'f' || ch in 'A'..'F' }
    }
  }

  private fun getPartFile(modelId: String): File =
    File(catalogRepository.getDownloadsTempDir(), "$modelId.tar.bz2.part")

  private fun updateState(modelId: String, state: ModelDownloadState) {
    _states.update { current ->
      current.toMutableMap().apply { put(modelId, state) }
    }
  }

  suspend fun importModelArchiveFromUri(
    context: Context,
    uri: Uri,
    targetModelId: String,
  ): Result<String> = importModelFromUris(context, listOf(uri), targetModelId)

  suspend fun importModelFromUris(
    context: Context,
    uris: List<Uri>,
    targetModelId: String,
  ): Result<String> = withContext(ioDispatcher) {
    if (uris.isEmpty()) {
      return@withContext Result.failure(IllegalArgumentException("لم يتم اختيار أي ملف من ذاكرة الهاتف"))
    }
    val catalog = catalogRepository.loadCatalog()
    val spec = catalog.models.firstOrNull { it.id == targetModelId }
      ?: return@withContext Result.failure(IllegalArgumentException("النموذج غير موجود في الكتالوج"))
    val vadSpec = catalog.vadDependency

    try {
      updateState(spec.id, ModelDownloadState.Verifying("جاري قراءة واستيراد ملفات الحزمة..."))

      val multiStagingDir = catalogRepository.getMultiFileDownloadDir(spec.id)
      val savedNames = mutableListOf<String>()
      var extractedArchiveFile: File? = null

      for (uri in uris) {
        val rawName = resolveDisplayName(context, uri)
        val safeName = File(rawName).name.ifBlank { "imported_file_${System.currentTimeMillis()}" }
        val tempImport = File(catalogRepository.getDownloadsTempDir(), "import_${spec.id}_$safeName")
        tempImport.parentFile?.mkdirs()
        if (tempImport.exists()) tempImport.delete()

        context.contentResolver.openInputStream(uri)?.use { input ->
          FileOutputStream(tempImport).use { output ->
            input.copyTo(output)
          }
        } ?: return@withContext Result.failure(IOException("تعذر قراءة الملف المحدد: $safeName"))

        if (tempImport.length() == 0L) {
          tempImport.delete()
          return@withContext Result.failure(IOException("الملف $safeName فارغ"))
        }

        val archiveType = detectArchiveType(safeName, tempImport)
        if (archiveType != ArchiveType.NONE) {
          extractedArchiveFile = tempImport
          updateState(spec.id, ModelDownloadState.Verifying("جاري فك ضغط $safeName..."))
          val stagingDir = File(catalogRepository.getDownloadsTempDir(), "${spec.id}_staging")
          if (stagingDir.exists()) stagingDir.deleteRecursively()
          stagingDir.mkdirs()

          when (archiveType) {
            ArchiveType.TAR_BZ2 -> TarBz2Extractor.extract(tempImport, stagingDir)
            ArchiveType.TAR_GZ -> extractTarGz(tempImport, stagingDir)
            ArchiveType.ZIP -> extractZip(tempImport, stagingDir)
            ArchiveType.NONE -> Unit
          }

          // Extract Silero VAD if bundled inside the archive
          val bundledVad = stagingDir.walkTopDown().firstOrNull {
            it.isFile && it.name.equals(vadSpec.fileName, ignoreCase = true) && it.length() >= 100_000L
          }
          if (bundledVad != null) {
            val vadDest = catalogRepository.getVadFile(vadSpec)
            vadDest.parentFile?.mkdirs()
            bundledVad.copyTo(vadDest, overwrite = true)
          }

          val archiveSha = CryptoUtils.sha256(tempImport)
          tempImport.delete()

          val installDir = catalogRepository.getModelInstallDir(spec.id)
          if (installDir.exists()) installDir.deleteRecursively()
          if (!stagingDir.renameTo(installDir)) {
            stagingDir.copyRecursively(installDir, overwrite = true)
            stagingDir.deleteRecursively()
          }

          ensureVadReadyForImport(context, spec, vadSpec)?.let { vadFailure ->
            refreshAllStates()
            return@withContext Result.failure(IllegalStateException(vadFailure))
          }

          val manifest = buildAndSaveManifest(spec.id, installDir, archiveSha)
          val verifyResult = catalogRepository.resolveAndVerifyModel(spec, vadSpec, verifyChecksums = true)
          if (verifyResult.isFailure) {
            catalogRepository.deleteModel(spec.id)
            val errMsg = verifyResult.exceptionOrNull()?.message ?: "ملفات الأرشيف غير مكتملة أو لا تطابق هذا النموذج"
            updateState(spec.id, ModelDownloadState.Failed(errMsg, canResume = false))
            return@withContext Result.failure(IllegalStateException(errMsg))
          }

          backupModelToPublicDownloads(context, spec.id, installDir)
          val totalDisk = catalogRepository.calculateInstallDiskSize(spec.id)
          updateState(
            spec.id,
            ModelDownloadState.Installed(
              verifiedSha256 = manifest.archiveSha256,
              totalSizeOnDiskBytes = totalDisk,
            ),
          )
          return@withContext Result.success("تم استيراد وتثبيت ${spec.name} بنجاح!")
        } else if (safeName.equals(vadSpec.fileName, ignoreCase = true)) {
          val vadDest = catalogRepository.getVadFile(vadSpec)
          vadDest.parentFile?.mkdirs()
          tempImport.copyTo(vadDest, overwrite = true)
          tempImport.delete()
          savedNames.add(safeName)
        } else {
          val destFile = File(multiStagingDir, safeName)
          if (!tempImport.renameTo(destFile)) {
            tempImport.copyTo(destFile, overwrite = true)
            tempImport.delete()
          }
          savedNames.add(safeName)
        }
      }

      if (extractedArchiveFile == null) {
        // Also inspect public Download/AlawniVoice/<spec.id> for any complementary files
        adoptComplementaryFilesFromPublicDownloads(spec, multiStagingDir, vadSpec)

        val stagedFiles = multiStagingDir.listFiles()?.filter { it.isFile && !it.name.endsWith(".part") }.orEmpty()
        val missingRoles = findMissingRoles(spec, stagedFiles)
        if (missingRoles.isNotEmpty()) {
          val stagedBytes = stagedFiles.sumOf { it.length() }
          updateState(
            spec.id,
            ModelDownloadState.Paused(
              downloadedBytes = stagedBytes,
              totalBytes = spec.downloadSizeBytes,
            ),
          )
          val msg = "تم حفظ (${savedNames.joinToString("، ")}). المتبقي لاكتمال الحزمة: ${missingRoles.joinToString("، ")} — اخترها عبر \"استيراد\" أو اضغط \"تنزيل\"."
          return@withContext Result.success(msg)
        }

        ensureVadReadyForImport(context, spec, vadSpec)?.let { vadFailure ->
          val stagedBytes = stagedFiles.sumOf { it.length() }
          updateState(spec.id, ModelDownloadState.Paused(stagedBytes, spec.downloadSizeBytes))
          return@withContext Result.failure(IllegalStateException(vadFailure))
        }

        updateState(spec.id, ModelDownloadState.Verifying("جاري تجميع وتثبيت ملفات النموذج..."))
        val installDir = catalogRepository.getModelInstallDir(spec.id)
        if (installDir.exists()) installDir.deleteRecursively()
        val modelSubDir = File(installDir, spec.extractedDirName).apply { mkdirs() }
        for (file in stagedFiles) {
          val dst = File(modelSubDir, file.name)
          if (!file.renameTo(dst)) {
            file.copyTo(dst, overwrite = true)
            file.delete()
          }
        }
        multiStagingDir.deleteRecursively()

        val manifest = buildAndSaveManifest(spec.id, installDir, overrideArchiveSha = null)
        val verifyResult = catalogRepository.resolveAndVerifyModel(spec, vadSpec, verifyChecksums = true)
        if (verifyResult.isFailure) {
          catalogRepository.deleteModel(spec.id)
          val errMsg = verifyResult.exceptionOrNull()?.message ?: "تعذر التحقق من ملفات النموذج المستوردة"
          updateState(spec.id, ModelDownloadState.Failed(errMsg, canResume = false))
          return@withContext Result.failure(IllegalStateException(errMsg))
        }

        backupModelToPublicDownloads(context, spec.id, installDir)
        val totalDisk = catalogRepository.calculateInstallDiskSize(spec.id)
        updateState(
          spec.id,
          ModelDownloadState.Installed(
            verifiedSha256 = manifest.archiveSha256,
            totalSizeOnDiskBytes = totalDisk,
          ),
        )
        return@withContext Result.success("تم استيراد وتثبيت ${spec.name} بنجاح!")
      }

      refreshAllStates()
      Result.success("تم الاستيراد بنجاح")
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      refreshAllStates()
      Result.failure(IllegalStateException(e.message ?: "تعذر استيراد الحزمة من ذاكرة الهاتف"))
    }
  }

  private suspend fun ensureVadReadyForImport(
    context: Context,
    spec: SpeechModelSpec,
    vadSpec: VadDependencySpec,
  ): String? {
    if (!spec.requiresVad) return null
    val vadFile = catalogRepository.getVadFile(vadSpec)
    if (vadFile.exists() && vadFile.length() >= 100_000L) return null

    // Check Download/AlawniVoice/vad/silero_vad.onnx if present on disk
    val publicVad = File(
      Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS),
      "AlawniVoice/vad/${vadSpec.fileName}",
    )
    if (publicVad.exists() && publicVad.canRead() && publicVad.length() >= 100_000L) {
      vadFile.parentFile?.mkdirs()
      runCatching { publicVad.copyTo(vadFile, overwrite = true) }
      if (vadFile.exists() && vadFile.length() >= 100_000L) return null
    }

    // Attempt tiny 644 KB download if online
    return try {
      updateState(spec.id, ModelDownloadState.Verifying("جاري تنزيل كاشف الصوت Silero VAD (644 KB)..."))
      downloadSingleFileWithRetry(
        modelId = spec.id,
        url = vadSpec.downloadUrl,
        targetFile = vadFile,
        expectedTotalBytes = vadSpec.sizeBytes,
        expectedSha256 = vadSpec.expectedSha256,
        maxRetries = 1,
        isAuxiliary = true,
        baseDownloadedBytes = 0L,
        mainTotalBytes = spec.downloadSizeBytes,
        statusPrefix = "تنزيل Silero VAD...",
      )
      backupFileToPublicDownloads(context, "vad", vadFile)
      null
    } catch (_: Exception) {
      "ملفات النموذج جاهزة، ولكن يلزم ملف ${vadSpec.fileName} (644 KB): اتصل بالإنترنت ثانية أو حدد ${vadSpec.fileName} مع الملفات."
    }
  }

  private fun adoptComplementaryFilesFromPublicDownloads(
    spec: SpeechModelSpec,
    stagingDir: File,
    vadSpec: VadDependencySpec,
  ) {
    runCatching {
      val root = File(
        Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS),
        "AlawniVoice",
      )
      val modelPublicDir = File(root, spec.id)
      if (modelPublicDir.exists() && modelPublicDir.isDirectory && modelPublicDir.canRead()) {
        modelPublicDir.walkTopDown().filter { it.isFile && it.canRead() && it.length() > 0L }.forEach { src ->
          val dst = File(stagingDir, src.name)
          if (!dst.exists() || dst.length() == 0L) {
            src.copyTo(dst, overwrite = true)
          }
        }
      }
      val publicVad = File(root, "vad/${vadSpec.fileName}")
      val localVad = catalogRepository.getVadFile(vadSpec)
      if (spec.requiresVad && !localVad.exists() && publicVad.exists() && publicVad.canRead() && publicVad.length() >= 100_000L) {
        localVad.parentFile?.mkdirs()
        publicVad.copyTo(localVad, overwrite = true)
      }
    }
  }

  private fun buildAndSaveManifest(
    modelId: String,
    installDir: File,
    overrideArchiveSha: String?,
  ): InstalledModelManifest {
    val fileChecksums = LinkedHashMap<String, String>()
    val fileSizes = LinkedHashMap<String, Long>()
    installDir.walkTopDown().filter { it.isFile && it.name != "alawni_manifest.json" }.forEach { file ->
      val rel = file.relativeTo(installDir).path.replace('\\', '/')
      fileSizes[rel] = file.length()
      if (file.name.endsWith(".onnx", ignoreCase = true) ||
        file.name.endsWith(".ort", ignoreCase = true) ||
        file.name.endsWith("tokens.txt", ignoreCase = true) ||
        file.name == "bpe.model"
      ) {
        fileChecksums[rel] = CryptoUtils.sha256(file)
      }
    }
    val compositeSha = overrideArchiveSha ?: CryptoUtils.sha256(
      fileChecksums.entries.sortedBy { it.key }.joinToString("|") { "${it.key}:${it.value}" }.toByteArray(),
    )
    val manifest = InstalledModelManifest(
      modelId = modelId,
      archiveSha256 = compositeSha,
      fileChecksums = fileChecksums,
      fileSizes = fileSizes,
      installedAtMillis = System.currentTimeMillis(),
    )
    catalogRepository.saveManifest(manifest)
    return manifest
  }

  private fun findMissingRoles(spec: SpeechModelSpec, files: List<File>): List<String> {
    val missing = mutableListOf<String>()
    val hasTokens = files.any { it.name.endsWith("tokens.txt", ignoreCase = true) && it.length() > 0L }
    if (!hasTokens) missing.add("tokens.txt")

    when (spec.resolvedEngineType()) {
      EngineType.WHISPER_VAD -> {
        if (files.none { it.name.contains("encoder", ignoreCase = true) && it.name.endsWith(".onnx", true) && it.length() > 0L }) {
          missing.add("encoder*.onnx")
        }
        if (files.none { it.name.contains("decoder", ignoreCase = true) && it.name.endsWith(".onnx", true) && it.length() > 0L }) {
          missing.add("decoder*.onnx")
        }
      }
      EngineType.NEMO_TRANSDUCER_VAD, EngineType.ZIPFORMER_ONLINE -> {
        if (files.none { it.name.contains("encoder", ignoreCase = true) && it.name.endsWith(".onnx", true) && it.length() > 0L }) {
          missing.add("encoder*.onnx")
        }
        if (files.none { it.name.contains("decoder", ignoreCase = true) && it.name.endsWith(".onnx", true) && it.length() > 0L }) {
          missing.add("decoder*.onnx")
        }
        if (files.none { it.name.contains("joiner", ignoreCase = true) && it.name.endsWith(".onnx", true) && it.length() > 0L }) {
          missing.add("joiner*.onnx")
        }
      }
      EngineType.NEMO_CTC_VAD, EngineType.OMNILINGUAL_CTC_VAD -> {
        if (files.none { (it.name.endsWith(".onnx", true) || it.name.endsWith(".ort", true)) && it.length() > 0L }) {
          missing.add("model.int8.onnx")
        }
      }
    }
    return missing
  }

  private fun resolveDisplayName(context: Context, uri: Uri): String {
    runCatching {
      context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { cursor ->
        if (cursor.moveToFirst()) {
          val idx = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
          if (idx >= 0) {
            val name = cursor.getString(idx)
            if (!name.isNullOrBlank()) return name
          }
        }
      }
    }
    return uri.lastPathSegment?.substringAfterLast('/') ?: "model_file"
  }

  private enum class ArchiveType { NONE, TAR_BZ2, TAR_GZ, ZIP }

  private fun detectArchiveType(fileName: String, file: File): ArchiveType {
    val header = ByteArray(4)
    val read = runCatching {
      FileInputStream(file).use { it.read(header) }
    }.getOrDefault(0)
    if (read >= 3 && header[0] == 0x42.toByte() && header[1] == 0x5A.toByte() && header[2] == 0x68.toByte()) {
      return ArchiveType.TAR_BZ2
    }
    if (read >= 2 && header[0] == 0x1F.toByte() && header[1] == 0x8B.toByte()) {
      return ArchiveType.TAR_GZ
    }
    if (read >= 4 && header[0] == 0x50.toByte() && header[1] == 0x4B.toByte() && header[2] == 0x03.toByte() && header[3] == 0x04.toByte()) {
      return ArchiveType.ZIP
    }
    val lower = fileName.lowercase()
    return when {
      lower.endsWith(".tar.bz2") || lower.endsWith(".tbz2") || lower.endsWith(".tbz") -> ArchiveType.TAR_BZ2
      lower.endsWith(".tar.gz") || lower.endsWith(".tgz") -> ArchiveType.TAR_GZ
      lower.endsWith(".zip") -> ArchiveType.ZIP
      else -> ArchiveType.NONE
    }
  }

  private fun extractTarGz(archiveFile: File, destinationDir: File) {
    val canonicalDest = destinationDir.canonicalFile
    FileInputStream(archiveFile).use { fis ->
      BufferedInputStream(fis, 64 * 1024).use { bis ->
        GzipCompressorInputStream(bis, true).use { gzIn ->
          TarArchiveInputStream(gzIn).use { tarIn ->
            var entry = tarIn.nextEntry
            val buffer = ByteArray(32 * 1024)
            while (entry != null) {
              val entryName = entry.name.trimStart('/')
              val canonicalOut = File(canonicalDest, entryName).canonicalFile
              if (!canonicalOut.path.startsWith(canonicalDest.path + File.separator) &&
                canonicalOut.path != canonicalDest.path
              ) {
                throw SecurityException("مسار غير آمن داخل الأرشيف: ${entry.name}")
              }
              if (entry.isDirectory) {
                canonicalOut.mkdirs()
              } else {
                canonicalOut.parentFile?.mkdirs()
                canonicalOut.outputStream().use { out ->
                  while (true) {
                    val read = tarIn.read(buffer)
                    if (read <= 0) break
                    out.write(buffer, 0, read)
                  }
                }
              }
              entry = tarIn.nextEntry
            }
          }
        }
      }
    }
  }

  private fun extractZip(archiveFile: File, destinationDir: File) {
    val canonicalDest = destinationDir.canonicalFile
    ZipInputStream(BufferedInputStream(FileInputStream(archiveFile), 64 * 1024)).use { zipIn ->
      var entry = zipIn.nextEntry
      val buffer = ByteArray(32 * 1024)
      while (entry != null) {
        val entryName = entry.name.trimStart('/')
        val canonicalOut = File(canonicalDest, entryName).canonicalFile
        if (!canonicalOut.path.startsWith(canonicalDest.path + File.separator) &&
          canonicalOut.path != canonicalDest.path
        ) {
          throw SecurityException("مسار غير آمن داخل الأرشيف: ${entry.name}")
        }
        if (entry.isDirectory) {
          canonicalOut.mkdirs()
        } else {
          canonicalOut.parentFile?.mkdirs()
          canonicalOut.outputStream().use { out ->
            while (true) {
              val read = zipIn.read(buffer)
              if (read <= 0) break
              out.write(buffer, 0, read)
            }
          }
        }
        zipIn.closeEntry()
        entry = zipIn.nextEntry
      }
    }
  }

  private fun backupModelToPublicDownloads(
    context: Context,
    modelId: String,
    installDir: File,
  ) {
    runCatching {
      installDir.walkTopDown()
        .filter { it.isFile && it.name != "alawni_manifest.json" && it.length() > 0L }
        .forEach { file ->
          backupFileToPublicDownloads(context, modelId, file)
        }
    }
  }

  private fun backupFileToPublicDownloads(
    context: Context,
    subFolder: String,
    sourceFile: File,
  ) {
    runCatching {
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
        val resolver = context.contentResolver
        val relativePath = "${Environment.DIRECTORY_DOWNLOADS}/AlawniVoice/$subFolder"
        val values = ContentValues().apply {
          put(MediaStore.Downloads.DISPLAY_NAME, sourceFile.name)
          put(MediaStore.Downloads.MIME_TYPE, "application/octet-stream")
          put(MediaStore.Downloads.RELATIVE_PATH, relativePath)
          put(MediaStore.Downloads.IS_PENDING, 1)
        }
        val uri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values) ?: return
        resolver.openOutputStream(uri)?.use { out ->
          FileInputStream(sourceFile).use { input ->
            input.copyTo(out)
          }
        }
        values.clear()
        values.put(MediaStore.Downloads.IS_PENDING, 0)
        resolver.update(uri, values, null, null)
      } else {
        val dir = File(
          Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS),
          "AlawniVoice/$subFolder",
        )
        if (!dir.exists()) dir.mkdirs()
        if (dir.canWrite()) {
          sourceFile.copyTo(File(dir, sourceFile.name), overwrite = true)
        }
      }
    }
  }

  companion object {
    fun defaultHttpClient(): OkHttpClient =
      OkHttpClient.Builder()
        .connectTimeout(20, TimeUnit.SECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .writeTimeout(60, TimeUnit.SECONDS)
        .followRedirects(true)
        .followSslRedirects(true)
        .build()
  }
}
