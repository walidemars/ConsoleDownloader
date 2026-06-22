import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

data class ChunkProgress(
    val id: Int,
    val total: Long,
    var downloaded: Long = 0
)

class ProgressTracker(private val chunks: List<Chunk>) {
    private val chunkProgress = chunks.associate {
        it.id to ChunkProgress(it.id, it.end - it.start + 1)
    }.toMutableMap()
    private val mutex = Mutex()

    suspend fun updateChunk(chunkId: Int, bytes: Long) {
        mutex.withLock {
            chunkProgress[chunkId]?.let {
                it.downloaded += bytes
            }
        }
    }

    suspend fun getAllProgress(): List<ChunkProgress> {
        return mutex.withLock {
            chunkProgress.values.toList().sortedBy { it.id }
        }
    }

    suspend fun getTotalDownloaded(): Long {
        return mutex.withLock {
            chunkProgress.values.sumOf { it.downloaded }
        }
    }

    suspend fun resetChunk(chunkId: Int) {
        mutex.withLock {
            chunkProgress[chunkId]?.downloaded = 0L
        }
    }

    suspend fun getChunkDownloaded(chunkId: Int): Long {
        return mutex.withLock {
            chunkProgress[chunkId]?.downloaded ?: 0L
        }
    }
}

private var firstDisplay = true
suspend fun displayChunksProgress(tracker: ProgressTracker, totalSize: Long) {

    val chunksProgress = tracker.getAllProgress()

    // Очищаем предыдущий вывод (поднимаем курсор на количество строк + 2)
    if (!firstDisplay) {
        repeat(chunksProgress.size + 3) {
            print("\u001B[1A")
            print("\u001B[0K")
        }
    }
    firstDisplay = false

    println("\n=== Прогресс загрузки по чанкам ===")

    chunksProgress.forEach { progress ->
        val percent = if (progress.total > 0) {
            progress.downloaded * 100.0 / progress.total
        } else 0.0

        println("Чанк ${progress.id}: ${String.format("%5.1f", percent)}% | ${formatSize(progress.downloaded)} / ${formatSize(progress.total)}")
    }

    val totalDownloaded = tracker.getTotalDownloaded()
    val totalPercent = totalDownloaded * 100.0 / totalSize

    println("─".repeat(50))
    println("ОБЩИЙ:  ${String.format("%5.1f", totalPercent)}% | ${formatSize(totalDownloaded)} / ${formatSize(totalSize)}")
}

