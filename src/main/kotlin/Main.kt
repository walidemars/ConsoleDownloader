import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.utils.io.*
import kotlinx.coroutines.*
import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.concurrent.atomic.AtomicLong

// главная функция

fun main() = runBlocking {
    println("=== Console Downloader ===")
    println()

    while (true) {
        print("\nВведите команду (download / exit): ")
        val command = readlnOrNull()?.trim()?.lowercase() ?: break

        when (command) {
            "download" -> {
                print("Введите URL файла: ")
                val url = readlnOrNull() ?: continue

                print("Количество потоков (1-8, по умолчанию 4): ")
                val threadsInput = readlnOrNull()?.toIntOrNull()
                val threads = when {
                    threadsInput == null -> 4
                    threadsInput < 1 -> 1
                    threadsInput > 8 -> 8
                    else -> threadsInput
                }

                println()
                downloadFile(url, threads)
            }
            "exit" -> {
                println("До свидания!")
                break
            }
            else -> println("Неизвестная команда. Используйте download или exit")
        }
    }
}

// логика загрузки
suspend fun downloadFile(url: String, threadCount: Int) {
    println("Начинаем загрузку: $url")
    println("Количество потоков: $threadCount")

    val client = HttpClient(CIO)
    val startTime = System.currentTimeMillis()

    try {
        // получаем информацию о файле
        println("Получаем информацию о файле...")
        val headResponse = client.head(url)

        // получаем размер файла
        val fileSize = headResponse.headers[HttpHeaders.ContentLength]?.toLongOrNull()
            ?: error("Не удалось определить размер файла")

        println("Размер файла: ${formatSize(fileSize)}")

        // узнаем возможность параллельной загрузки
        val supportsResume = headResponse.headers[HttpHeaders.AcceptRanges]
            ?.contains("bytes", ignoreCase = true) == true

        // рассчитываем чанки
        val actualThreads = if (supportsResume) {
            if (threadCount > fileSize / (1024 * 1024)) {
                maxOf(1, (fileSize / (1024 * 1024)).toInt()) // 1Мб ограничение
            } else {
                threadCount
            }
        } else {
            1
        }

        val chunks = calculateChunks(fileSize, actualThreads)
        println("Файл разделён на ${chunks.size} частей")

        // создаём папку для загрузок
        val downloadDir = File("downloads")
        if (!downloadDir.exists()) {
            downloadDir.mkdir()
            println("Создана папка: downloads")
        }

        // определяем имя файла
        val fileName = url.substringAfterLast('/').takeIf { it.isNotBlank() } ?: "file"
        val outputFile = File(downloadDir, fileName)

        println("Сохраняем в: ${outputFile.absolutePath}")

        // выделяем место на диске
        val channel = RandomAccessFile(outputFile, "rw").channel
        channel.truncate(fileSize)
        println("Место на диске выделено")

        // счётчик скачанных байт
        val downloadedBytes = AtomicLong(0L)
        val startTime = System.currentTimeMillis()

        // запускаем параллельную загрузку
        println("\nНачинаем загрузку...")
        println()

        val progressTracker = ProgressTracker(chunks)

        coroutineScope {

            // визуализируем прогресс загрузки
            val progressJob = launch(Dispatchers.IO) {
                while (isActive) {
                    displayChunksProgress(progressTracker, fileSize)
                    delay(500)
                }
            }

            val jobs = chunks.map { chunk ->
                async(Dispatchers.IO) {
                    downloadChunk(
                        client,
                        url,
                        channel,
                        chunk,
                        downloadedBytes,
                        progressTracker
                    )
                }
            }
            jobs.awaitAll()
            progressJob.cancel()
        }
        channel.close()

        // финальный вывод
        val elapsedSeconds = (System.currentTimeMillis() - startTime) / 1000
        println()
        println("\n=========================================")
        println("ЗАГРУЗКА ЗАВЕРШЕНА!")
        println("Файл: ${outputFile.name}")
        println("Размер: ${formatSize(fileSize)}")
        println("Время: ${formatTime(elapsedSeconds)}")
        println("Средняя скорость: ${formatSize(fileSize / maxOf(1, elapsedSeconds))}/с")
        println("=========================================")

    } catch (e: Exception) {
        println("Произошла ошибка: ${e.message}")
    } finally {
        client.close()
    }
}

data class Chunk(
    val id: Int,
    val start: Long,
    val end: Long
)

// расчёт размера чанков

fun calculateChunks(fileSize: Long, threadCount: Int): List<Chunk> {
    val chunks = mutableListOf<Chunk>()
    val chunkSize = fileSize / threadCount

    for (i in 0 until threadCount) {
        val start = i * chunkSize
        val end = if (i == threadCount - 1) {
            fileSize - 1
        } else {
            start + chunkSize - 1
        }
        chunks.add(Chunk(i, start, end))
    }
    return chunks
}

// загрузка одного чанка
suspend fun downloadChunk(
    client: HttpClient,
    url: String,
    fileChannel: FileChannel,
    chunk: Chunk,
    downloadedBytes: AtomicLong,
    progressTracker: ProgressTracker
) {
    // 3 попытки загрузки чанка
    var attempts = 0

    while (attempts < 3) {
        try {
            client.prepareGet(url) {
                header(HttpHeaders.Range, "bytes=${chunk.start}-${chunk.end}")
            }.execute() { response ->
                if (response.status != HttpStatusCode.PartialContent) {
                    error("Сервер не поддерживает докачку")
                }

                val channel = response.bodyAsChannel()
                val buffer = ByteArray(64 * 1024)
                var position = chunk.start

                while (!channel.isClosedForRead) {
                    val bytesRead = channel.readAvailable(buffer)
                    if (bytesRead <= 0) break

                    val byteBuffer = ByteBuffer.wrap(buffer, 0, bytesRead)
                    while (byteBuffer.hasRemaining()) {
                        fileChannel.write(byteBuffer, position)
                    }
                    position += bytesRead
                    downloadedBytes.addAndGet(bytesRead.toLong())
                    progressTracker.updateChunk(chunk.id, bytesRead.toLong())
                }
            }
            return
        }
        catch (e: Exception) {
            attempts++
            delay(1000L * attempts)
            if (attempts == 3) {
                throw RuntimeException("Ошибка при загрузку чанка ${chunk.id}", e)
            }
        }
    }
}

// вспомогательные функции

fun formatSize(bytes: Long): String {
    return when {
        bytes < 1024 -> "$bytes B"
        bytes < 1024 * 1024 -> String.format("%.1f KB", bytes / 1024.0)
        bytes < 1024 * 1024 * 1024 -> String.format("%.1f MB", bytes / (1024.0 * 1024))
        else -> String.format("%.2f GB", bytes / (1024.0 * 1024 * 1024))
    }
}

fun formatTime(seconds: Long): String {
    val minutes = seconds / 60
    val sec = seconds % 60
    return if (minutes > 0) {
        "$minutes мин $sec сек"
    } else {
        "$sec сек"
    }
}
