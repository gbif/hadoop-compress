/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.hadoop.compress.d2;

import org.gbif.hadoop.compress.d2.zip.ModalZipOutputStream;
import org.gbif.hadoop.compress.d2.zip.ZipEntry;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Random;
import java.util.zip.CRC32;
import java.util.zip.Inflater;
import java.util.zip.ZipInputStream;

import org.apache.hadoop.io.compress.CodecPool;
import org.apache.hadoop.io.compress.CompressionOutputStream;
import org.apache.hadoop.io.compress.Compressor;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class D2CompressorStreamTest {

  private static byte[] decompressD2(byte[] d2) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    D2Utils.decompress(D2Utils.prepareD2Stream(new ByteArrayInputStream(d2)), out);
    return out.toByteArray();
  }

  private static long crc32(byte[] data) {
    CRC32 crc = new CRC32();
    crc.update(data);
    return crc.getValue();
  }

  private static D2Footer footerOf(byte[] d2) {
    return D2Footer.buildFooter(
        Arrays.copyOfRange(d2, d2.length - D2Footer.FOOTER_LENGTH, d2.length));
  }

  @Test
  public void testSmallRowWritesCompressTightlyAndMergeToZip() throws IOException {
    ByteArrayOutputStream raw = new ByteArrayOutputStream();
    ByteArrayOutputStream d2Out = new ByteArrayOutputStream();
    try (D2CompressorStream d2 = new D2CompressorStream(d2Out)) {
      for (int i = 0; i < 20_000; i++) {
        byte[] id = String.valueOf(1_000_000_000L + i * 7919L).getBytes(StandardCharsets.US_ASCII);
        raw.write(id);
        raw.write('\n');
        d2.write(id);
        d2.write('\n');
      }
    }
    byte[] rawBytes = raw.toByteArray();
    byte[] d2Bytes = d2Out.toByteArray();
    int payloadLen = d2Bytes.length - D2Footer.FOOTER_LENGTH;
    D2Footer footer = footerOf(d2Bytes);
    assertEquals(rawBytes.length, footer.getUncompressedLength());
    assertEquals(payloadLen, footer.getCompressedLength());
    assertEquals(crc32(rawBytes), footer.getCrc());
    assertTrue("Expected <45% of raw size, got " + payloadLen,
        payloadLen * 100L < rawBytes.length * 45L);
    assertArrayEquals(rawBytes, decompressD2(d2Bytes));

    ByteArrayOutputStream zipOut = new ByteArrayOutputStream();
    try (ModalZipOutputStream zos = new ModalZipOutputStream(zipOut);
        D2CombineInputStream comb = new D2CombineInputStream(
            Collections.<InputStream>singletonList(new ByteArrayInputStream(d2Bytes)))) {
      ZipEntry ze = new ZipEntry("rows.csv");
      zos.putNextEntry(ze, ModalZipOutputStream.MODE.PRE_DEFLATED);
      D2Utils.copy(comb, zos);
      comb.close();
      ze.setSize(comb.getUncompressedLength());
      ze.setCompressedSize(comb.getCompressedLength());
      ze.setCrc(comb.getCrc32());
      zos.closeEntry();
    }
    ByteArrayOutputStream extracted = new ByteArrayOutputStream();
    try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zipOut.toByteArray()))) {
      assertEquals("rows.csv", zis.getNextEntry().getName());
      D2Utils.copy(zis, extracted);
    }
    assertArrayEquals(rawBytes, extracted.toByteArray());
  }

  @Test
  public void testReusePostCloseStatsAndResetGuards() throws IOException {
    D2Codec codec = new D2Codec();
    D2Compressor comp = codec.createCompressor();
    byte[] partA = "gbifid\n100001\n".getBytes(StandardCharsets.UTF_8);
    byte[] partB = "200001\n200002\n".getBytes(StandardCharsets.UTF_8);

    ByteArrayOutputStream outA = new ByteArrayOutputStream();
    CompressionOutputStream sA = codec.createOutputStream(outA, comp);
    sA.write(partA);
    sA.finish();
    int lenA = outA.size();
    sA.finish();
    sA.close();
    assertEquals(lenA, outA.size());
    assertEquals(partA.length, comp.getBytesRead());
    assertEquals(crc32(partA), comp.getCRC32());

    // Direct reuse without explicit reset() must clear previous CRC and lengths, including empty parts.
    ByteArrayOutputStream outB = new ByteArrayOutputStream();
    try (CompressionOutputStream sB = codec.createOutputStream(outB, comp)) {
      sB.write(partB);
    }
    assertEquals(partB.length, footerOf(outB.toByteArray()).getUncompressedLength());
    assertEquals(crc32(partB), footerOf(outB.toByteArray()).getCrc());

    ByteArrayOutputStream outEmpty = new ByteArrayOutputStream();
    try (CompressionOutputStream ignored = codec.createOutputStream(outEmpty, comp)) {
      // empty part
    }
    assertEquals(0L, footerOf(outEmpty.toByteArray()).getCrc());

    // Closed wrapper must not reset a compressor recycled by CodecPool.
    Compressor pooled = CodecPool.getCompressor(codec);
    try {
      CompressionOutputStream first = codec.createOutputStream(new ByteArrayOutputStream(), pooled);
      first.write(partA);
      first.close();
      CodecPool.returnCompressor(pooled);
      pooled = CodecPool.getCompressor(codec);
      ByteArrayOutputStream outP = new ByteArrayOutputStream();
      try (CompressionOutputStream second = codec.createOutputStream(outP, pooled)) {
        second.write(partB);
        try {
          first.resetState();
          fail("Closed stream must reject resetState()");
        } catch (IOException expected) {
          // expected
        }
      }
      assertArrayEquals(partB, decompressD2(outP.toByteArray()));
    } finally {
      CodecPool.returnCompressor(pooled);
    }
  }

  @Test
  public void testExplicitFlushMakesDataReadable() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] a = "chunk-a\n".getBytes(StandardCharsets.UTF_8);
    byte[] b = "chunk-b\n".getBytes(StandardCharsets.UTF_8);
    Inflater inf = new Inflater(true);
    try (D2CompressorStream d2 = new D2CompressorStream(out)) {
      d2.write(a);
      assertEquals(0, out.size());
      d2.flush();
      int afterFlush = out.size();
      assertTrue(afterFlush > 0);
      byte[] buf = new byte[64];
      inf.setInput(out.toByteArray());
      assertArrayEquals(a, Arrays.copyOf(buf, inf.inflate(buf)));
      d2.flush();
      assertEquals(afterFlush, out.size());
      d2.write(b);
    } finally {
      inf.end();
    }
    assertArrayEquals("chunk-a\nchunk-b\n".getBytes(StandardCharsets.UTF_8),
        decompressD2(out.toByteArray()));
  }

  @Test
  public void testSinkFailureDoesNotReplayOrEmitFooter() {
    final IOException boom = new IOException("sink failed");
    final int[] writesAfterFail = {0};
    OutputStream faultSink = new OutputStream() {
      private boolean failed;

      @Override
      public void write(int x) throws IOException {
        write(new byte[]{(byte) x}, 0, 1);
      }

      @Override
      public void write(byte[] arr, int off, int len) throws IOException {
        if (failed) {
          writesAfterFail[0]++;
          return;
        }
        failed = true;
        throw boom;
      }
    };
    byte[] random64k = new byte[65536];
    new Random(42).nextBytes(random64k);
    D2CompressorStream captured = null;
    try (D2CompressorStream d2 = new D2CompressorStream(faultSink)) {
      captured = d2;
      for (byte x : random64k) {
        d2.write(x & 0xFF);
      }
      d2.write('x');
      fail("Expected sink IOException");
    } catch (IOException caught) {
      assertSame(boom, caught);
      assertEquals(1, caught.getSuppressed().length);
      assertSame(boom, caught.getSuppressed()[0].getCause());
    }
    assertEquals(0, writesAfterFail[0]);
    try {
      captured.finish();
      fail("Retry finish() must fail");
    } catch (IOException e) {
      assertSame(boom, e.getCause());
    }
  }

  @Test(timeout = 10_000)
  public void testSmallOutputBufferAndStageBoundaries() throws IOException {
    byte[] data = new byte[65537];
    new Random(7).nextBytes(data);
    for (int sz : new int[]{65535, 65536, 65537}) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (D2CompressorStream d2 = new D2CompressorStream(out, new D2Compressor(), 4)) {
        d2.write(data, 0, sz);
        d2.write('\n');
      }
      byte[] expected = Arrays.copyOf(data, sz + 1);
      expected[sz] = '\n';
      assertArrayEquals(expected, decompressD2(out.toByteArray()));
    }
    try {
      new D2CompressorStream(new ByteArrayOutputStream(), new D2Compressor(), 0);
      fail("Expected IllegalArgumentException");
    } catch (IllegalArgumentException expected) {
      // expected
    }
  }
}
