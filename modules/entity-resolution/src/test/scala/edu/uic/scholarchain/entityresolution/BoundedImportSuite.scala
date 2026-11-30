package edu.uic.scholarchain.entityresolution

import edu.uic.scholarchain.core.MatchEntityType
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import munit.FunSuite

class BoundedImportSuite extends FunSuite {
  private val packetRow =
    "{\"pair_id\":\"p1\",\"split\":\"final_evaluation\",\"category\":\"researcher\",\"left_id\":\"researcher:a\",\"right_id\":\"researcher:b\"}"

  private def hash(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"$b%02x").mkString

  private def withFile[A](suffix: String, content: Array[Byte])(f: Path => A): A = {
    val path = Files.createTempFile("bounded-import-", suffix)
    try { Files.write(path, content); f(path) }
    finally Files.deleteIfExists(path)
  }

  test("packet byte limit accepts an exact boundary and rejects one extra byte") {
    val content = (packetRow + "\n").getBytes(StandardCharsets.UTF_8)
    withFile(".jsonl", content) { path =>
      val loaded = GoldLabelImporter.loadPacket(path, hash(content), content.length)
      assertEquals(loaded.toOption.flatMap(_.get("p1")).map(_.leftId), Some("researcher:a"))
      assertEquals(
        GoldLabelImporter.loadPacket(path, hash(content), content.length - 1).left.toOption,
        Some("packet-byte-bound-exceeded")
      )
    }
  }

  test("packet record limit is checked before materializing the remaining rows") {
    val content = ((packetRow + "\n") * 2).getBytes(StandardCharsets.UTF_8)
    val withinLimit = (packetRow + "\n").getBytes(StandardCharsets.UTF_8)
    withFile(".jsonl", withinLimit) { path =>
      val loaded =
        GoldLabelImporter.loadPacket(path, hash(withinLimit), withinLimit.length, maxRecords = 1)
      assertEquals(loaded.toOption.flatMap(_.get("p1")).map(_.pairId), Some("p1"))
    }
    withFile(".jsonl", content) { path =>
      assertEquals(
        GoldLabelImporter
          .loadPacket(path, hash(content), content.length, maxRecords = 1)
          .left
          .toOption,
        Some("packet-record-bound-exceeded")
      )
    }
  }

  test("annotation byte and row limits retain their established errors") {
    val header =
      "pair_id,split,category,left_id,right_id,annotation_status,human_choice,human_rationale,reviewer_identity,reviewed_at\n"
    val csv =
      (header + "p1,final_evaluation,researcher,researcher:a,researcher:b,reviewed,same,note,reviewer,2026-01-01\n")
        .getBytes(StandardCharsets.UTF_8)
    val packet = Map(
      "p1" -> PacketMembership(
        "p1",
        MatchEntityType.Researcher,
        "researcher:a",
        "researcher:b",
        "v1",
        "h"
      )
    )
    withFile(".csv", csv) { path =>
      assertEquals(
        GoldLabelImporter
          .importCsv(path, packet, "v1", "h", maxBytes = csv.length - 1)
          .left
          .toOption,
        Some("annotation-byte-bound-exceeded")
      )
      assertEquals(
        GoldLabelImporter.importCsv(path, packet, "v1", "h", maxRows = 0).left.toOption,
        Some("annotation-row-bound-exceeded")
      )
    }
  }

  test("pair source map bounds a single long line and accepts an exact byte boundary") {
    val line =
      "{\"pair_id\":\"p1\",\"category\":\"work\",\"human_fields_excluded\":true,\"left\":{\"typed_source_id\":\"openalex-work:W1\",\"source_evidence\":{\"source\":\"openalex\",\"source_record_id\":\"W1\",\"title\":\"A\",\"year\":2020,\"authors\":[]}},\"right\":{\"typed_source_id\":\"openalex-work:W2\",\"source_evidence\":{\"source\":\"openalex\",\"source_record_id\":\"W2\",\"title\":\"B\",\"year\":2021,\"authors\":[]}}}"
    val content = (line + "\n").getBytes(StandardCharsets.UTF_8)
    withFile(".jsonl", content) { path =>
      val limit = line.getBytes(StandardCharsets.UTF_8).length
      val valid = PairSourceMap.load(
        path,
        "run-00000000-0000-4000-8000-000000000000",
        maxBytes = limit
      )
      assert(valid.isRight, valid.left.toOption.getOrElse("valid exact-boundary pair map failed"))
      val long = (" " * 4096 + "\n").getBytes(StandardCharsets.UTF_8)
      withFile(".jsonl", long) { longPath =>
        assertEquals(
          PairSourceMap.load(longPath, "run", maxBytes = 32).left.toOption,
          Some("pair-map-byte-bound-exceeded")
        )
      }
    }
  }
}
