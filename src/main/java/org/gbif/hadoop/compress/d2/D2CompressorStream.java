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

import java.io.IOException;
import java.io.OutputStream;

import org.apache.hadoop.io.compress.CompressorStream;

public class D2CompressorStream extends CompressorStream {

  private static final int DEFAULT_BUFFER_SIZE = 32768;
  private static final int INPUT_STAGE_SIZE = 65536;
  private static final int MIN_SYNC_BUFFER = 64; // zlib requires > 6 bytes for Z_SYNC_FLUSH
  private static final String BUFFER_SIZE_ENV_VAR = "D2_BUFFER_SIZE"; // Name of the environment variable

  private final D2Compressor compressor;
  private final byte[] staged = new byte[INPUT_STAGE_SIZE];
  private final byte[] oneByte = new byte[1];
  private int stagedLen;
  private boolean dirty;
  private boolean finished;
  private IOException failure;

  private static int requirePositive(int bufferSize) {
    if (bufferSize <= 0) {
      throw new IllegalArgumentException("Buffer size must be positive: " + bufferSize);
    }
    return bufferSize;
  }

  private static int getBufferSizeFromEnv() {
    String bufferSizeStr = System.getenv(BUFFER_SIZE_ENV_VAR);
    if (bufferSizeStr != null) {
      try {
        int parsed = Integer.parseInt(bufferSizeStr.trim());
        if (parsed > 0) {
          return parsed;
        }
      } catch (NumberFormatException e) {
        System.err.println("Invalid buffer size provided in environment variable. Using default buffer size.");
      }
    }
    return DEFAULT_BUFFER_SIZE;
  }

  public D2CompressorStream(OutputStream out, D2Compressor compressor, int bufferSize) {
    super(out, compressor, requirePositive(bufferSize));
    this.compressor = compressor;
    if (compressor.needsReset) {
      compressor.reset();
    }
  }

  public D2CompressorStream(OutputStream out, D2Compressor compressor) {
    this(out, compressor, getBufferSizeFromEnv());
  }

  public D2CompressorStream(OutputStream out) {
    this(out, new D2Compressor(), getBufferSizeFromEnv());
  }

  private void checkOpen(boolean allowFinished) throws IOException {
    if (failure != null) {
      throw new IOException("D2 stream previously failed", failure);
    }
    if (closed || (!allowFinished && finished)) {
      throw new IOException(finished ? "write beyond end of stream" : "Stream closed");
    }
  }

  private IOException fail(IOException e) {
    if (failure == null) {
      failure = e;
    }
    stagedLen = 0;
    dirty = false;
    compressor.needsReset = true;
    return e;
  }

  private void drainStage() throws IOException {
    if (stagedLen > 0) {
      int n = stagedLen;
      stagedLen = 0;
      super.write(staged, 0, n);
    }
  }

  private void syncFlush() throws IOException {
    drainStage();
    while (!compressor.needsInput()) {
      compress();
    }
    byte[] buf = buffer.length >= MIN_SYNC_BUFFER ? buffer : new byte[MIN_SYNC_BUFFER];
    int n;
    do {
      n = compressor.syncFlush(buf, 0, buf.length);
      if (n > 0) {
        out.write(buf, 0, n);
      }
    } while (n == buf.length);
  }

  @Override
  public void write(byte[] b, int off, int len) throws IOException {
    checkOpen(false);
    if ((off | len | (off + len) | (b.length - (off + len))) < 0) {
      throw new IndexOutOfBoundsException();
    }
    if (len == 0) {
      return;
    }
    try {
      dirty = true;
      if (len >= staged.length) {
        drainStage();
        super.write(b, off, len);
      } else {
        if (stagedLen + len > staged.length) {
          drainStage();
        }
        System.arraycopy(b, off, staged, stagedLen, len);
        stagedLen += len;
      }
    } catch (IOException e) {
      throw fail(e);
    }
  }

  @Override
  public void write(int b) throws IOException {
    oneByte[0] = (byte) b;
    write(oneByte, 0, 1);
  }

  @Override
  public void flush() throws IOException {
    checkOpen(true);
    try {
      if (!finished && (dirty || !compressor.needsInput())) {
        syncFlush();
        dirty = false;
      }
      super.flush();
    } catch (IOException e) {
      throw fail(e);
    }
  }

  /**
   * Ensure all bytes of the compressor buffer are flushed, and write the custom fixed length footer to the
   * underlying stream.
   *
   * <p>This avoids the behavior of the parent class where the deflater is instructed to finish which would
   * result in a 2 byte trailing footer (actually a header saying "last block" followed by no data). We avoid
   * that and append our own footer.
   */
  @Override
  public void finish() throws IOException {
    if (finished && failure == null) {
      return;
    }
    checkOpen(true);
    try {
      syncFlush();
      // Push the custom footer to the output stream, not deflation stream (important or lengths and CRC are adjusted)
      out.write(D2Footer.serialize(compressor.getBytesRead(), compressor.getBytesWritten(), compressor.getCRC32()));
      out.flush(); // and flush it
      dirty = false;
      finished = true;
      compressor.finishPart();
    } catch (IOException e) {
      throw fail(e);
    }
  }

  @Override
  public void resetState() throws IOException {
    checkOpen(true);
    stagedLen = 0;
    dirty = false;
    finished = false;
    super.resetState();
  }
}
