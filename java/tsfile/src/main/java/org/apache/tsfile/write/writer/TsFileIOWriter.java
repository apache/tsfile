/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tsfile.write.writer;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.encrypt.IEncryptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.encrypt.EncryptException;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkGroupHeader;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.FileEncryptionHeader;
import org.apache.tsfile.file.metadata.ChunkGroupMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.MeasurementMetadataIndexEntry;
import org.apache.tsfile.file.metadata.MetadataIndexNode;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.TsFileMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.MetadataIndexNodeType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.fileSystem.FSFactoryProducer;
import org.apache.tsfile.i18n.Messages;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.utils.BloomFilter;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.schema.Schema;
import org.apache.tsfile.write.writer.tsmiterator.TSMIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Queue;
import java.util.TreeMap;

import static org.apache.tsfile.file.metadata.MetadataIndexConstructor.addCurrentIndexNodeToQueue;
import static org.apache.tsfile.file.metadata.MetadataIndexConstructor.checkAndBuildLevelIndex;
import static org.apache.tsfile.file.metadata.MetadataIndexConstructor.generateRootNode;
import static org.apache.tsfile.file.metadata.MetadataIndexConstructor.splitDeviceByTable;

/**
 * TsFileIOWriter is used to construct metadata and write data stored in memory to output stream.
 */
public class TsFileIOWriter implements AutoCloseable {

  protected static final byte[] MAGIC_STRING_BYTES;
  public static final byte VERSION_NUMBER_BYTE;
  protected static final TSFileConfig TS_FILE_CONFIG = TSFileDescriptor.getInstance().getConfig();
  private static final Logger logger = LoggerFactory.getLogger(TsFileIOWriter.class);
  private static final Logger resourceLogger = LoggerFactory.getLogger("FileMonitor");

  static {
    MAGIC_STRING_BYTES = BytesUtils.stringToBytes(TSFileConfig.MAGIC_STRING);
    VERSION_NUMBER_BYTE = TSFileConfig.VERSION_NUMBER;
  }

  /** schema of this TsFile. */
  protected Schema schema = new Schema();

  protected TsFileOutput out;
  protected boolean canWrite = true;
  protected File file;

  // current flushed Chunk
  protected ChunkMetadata currentChunkMetadata;
  // current flushed ChunkGroup
  protected List<ChunkMetadata> chunkMetadataList = new ArrayList<>();
  // all flushed ChunkGroups
  protected List<ChunkGroupMetadata> chunkGroupMetadataList = new ArrayList<>();

  // Tracks flush page data. Raw chunk copies are omitted and the one-argument write may overcount.
  private long writtenPageDataSize;

  private long markedPosition;
  // Retries truncate bytes after mark, so their page bodies must also be removed from the count.
  private long markedPageDataSize;
  private IDeviceID currentChunkGroupDeviceId;

  // the two longs marks the index range of operations in current MemTable
  // and are serialized after MetaMarker.OPERATION_INDEX_RANGE to recover file-level range
  private long minPlanIndex;
  private long maxPlanIndex;

  // the following variable is used for memory control
  protected long maxMetadataSize;
  protected long currentChunkMetadataSize = 0L;
  protected File chunkMetadataTempFile;
  protected LocalTsFileOutput tempOutput;
  protected volatile boolean hasChunkMetadataInDisk = false;
  // record the total num of path in order to make bloom filter
  protected int pathCount = 0;
  private Path lastSerializePath = null;
  protected LinkedList<Long> endPosInCMTForDevice = new LinkedList<>();
  private volatile int chunkMetadataCount = 0;
  public static final String CHUNK_METADATA_TEMP_FILE_SUFFIX = ".meta";
  public static final String TABLE_POINT_COUNT_PROPERTY_PREFIX = "tablePointCount.";

  /**
   * File property written when {@link TSFileConfig#isAllowNonDecreasingTimestamps()} is enabled.
   * Its presence (value {@code "true"}) tells downstream readers that the file may contain
   * duplicate timestamps, so they must not assume strictly increasing times within a series.
   */
  public static final String ALLOW_NON_DECREASING_TIMESTAMPS_PROPERTY =
      "allowNonDecreasingTimestamps";

  private boolean generateTableSchema = false;

  protected String encryptLevel;

  protected String encryptType;

  protected String encryptKey;

  protected EncryptParameter encryptParameter;
  private EncryptParameter ownedEncryptParameter;
  private boolean newFileContextClaimed;

  private boolean fileStarted;

  private boolean encryptionHeaderWritten;

  private final List<FlushChunkMetadataListener> flushListeners = new ArrayList<>();

  protected String currentTable;

  protected long currentTableStartOffset;

  protected Map<String, Long> tableSizeMap = new HashMap<>();

  private final Map<String, byte[]> tsFileProperties = new HashMap<>();
  private final Map<String, Long> tablePointCountMap = new HashMap<>();
  private boolean recordTablePointCount;

  /** empty construct function. */
  protected TsFileIOWriter() {
    setEncryptParam(
        new EncryptParameter(TS_FILE_CONFIG.getEncryptType(), TS_FILE_CONFIG.getEncryptKey()));
  }

  protected TsFileIOWriter(EncryptParameter param) {
    setEncryptParam(param);
  }

  /**
   * for writing a new tsfile.
   *
   * @param file be used to output written data
   * @throws IOException if I/O error occurs
   */
  public TsFileIOWriter(File file) throws IOException {
    this(file, TS_FILE_CONFIG);
  }

  /**
   * Creates a writer and optionally records the number of non-null field points for each table in
   * the TsFile properties.
   */
  public TsFileIOWriter(File file, boolean recordTablePointCount) throws IOException {
    this(file);
    this.recordTablePointCount = recordTablePointCount;
  }

  public TsFileIOWriter(File file, EncryptParameter param) throws IOException {
    this(file, TS_FILE_CONFIG, param);
  }

  /** for test only */
  public TsFileIOWriter(File file, TSFileConfig conf) throws IOException {
    this(file, conf, new EncryptParameter(conf.getEncryptType(), conf.getEncryptKey()));
  }

  public TsFileIOWriter(File file, TSFileConfig conf, EncryptParameter param) throws IOException {
    prepareNewFileEncryption(param);
    this.file = file;
    try {
      this.out = FSFactoryProducer.getFileOutputFactory().getTsFileOutput(file.getPath(), false);
      if (resourceLogger.isDebugEnabled()) {
        resourceLogger.debug("{} writer is opened.", file.getName());
      }
      startFile();
    } catch (IOException | RuntimeException | Error e) {
      closeAfterNewFileFailure(e);
      throw e;
    }
  }

  /**
   * for writing a new tsfile.
   *
   * @param output be used to output written data
   */
  public TsFileIOWriter(TsFileOutput output) throws IOException {
    this.out = output;
    setEncryptParam(
        new EncryptParameter(TS_FILE_CONFIG.getEncryptType(), TS_FILE_CONFIG.getEncryptKey()));
    startFile();
  }

  public TsFileIOWriter(TsFileOutput output, EncryptParameter param) throws IOException {
    this.out = output;
    try {
      prepareNewFileEncryption(param);
      startFile();
    } catch (IOException | RuntimeException | Error e) {
      closeAfterNewFileFailure(e);
      throw e;
    }
  }

  private void prepareNewFileEncryption(EncryptParameter parameter) {
    if (parameter != null && parameter.isTdePageAead()) {
      ownedEncryptParameter = parameter.copy();
      try {
        ownedEncryptParameter.claimForNewFile();
      } catch (RuntimeException | Error e) {
        ownedEncryptParameter.close();
        throw e;
      }
      newFileContextClaimed = true;
      setEncryptParam(ownedEncryptParameter);
    } else {
      setEncryptParam(parameter);
    }
  }

  private void closeAfterNewFileFailure(Throwable failure) {
    try {
      if (out != null) {
        out.close();
      }
    } catch (IOException | RuntimeException e) {
      failure.addSuppressed(e);
    } finally {
      closeOwnedEncryptParameter();
    }
  }

  private void closeOwnedEncryptParameter() {
    if (ownedEncryptParameter != null) {
      ownedEncryptParameter.close();
    }
  }

  /** for test only */
  public TsFileIOWriter(TsFileOutput output, boolean test) {
    this.out = output;
    setEncryptParam(
        new EncryptParameter(TS_FILE_CONFIG.getEncryptType(), TS_FILE_CONFIG.getEncryptKey()));
  }

  /** for write with memory control */
  public TsFileIOWriter(File file, long maxMetadataSize) throws IOException {
    this(file);
    this.maxMetadataSize = maxMetadataSize;
    chunkMetadataTempFile = new File(file.getAbsolutePath() + CHUNK_METADATA_TEMP_FILE_SUFFIX);
  }

  public TsFileIOWriter(File file, long maxMetadataSize, EncryptParameter param)
      throws IOException {
    this(file, param);
    this.maxMetadataSize = maxMetadataSize;
    chunkMetadataTempFile = new File(file.getAbsolutePath() + CHUNK_METADATA_TEMP_FILE_SUFFIX);
  }

  public void setEncryptParam(String encryptLevel, String encryptType, String encryptKey) {
    if (encryptionHeaderWritten) {
      throw new EncryptException(Messages.get("error.write.encryption_context_immutable"));
    }
    this.encryptLevel = encryptLevel;
    this.encryptType = encryptType;
    this.encryptKey = encryptKey;
    this.encryptParameter = new EncryptParameter(encryptType, null);
  }

  public void setEncryptParam(EncryptParameter param) {
    if (encryptionHeaderWritten && encryptParameter != param) {
      throw new EncryptException(Messages.get("error.write.encryption_context_immutable"));
    }
    this.encryptParameter = param;
    if (param == null) {
      setEncryptParam("0", "org.apache.tsfile.encrypt.UNENCRYPTED", null);
    } else if (param.isTdePageAead()) {
      // File-level encryption metadata is persisted in FileEncryptionHeader. Legacy footer fields
      // stay explicitly unencrypted so wrapped key material is not duplicated.
      encryptLevel = "0";
      encryptType = "org.apache.tsfile.encrypt.UNENCRYPTED";
      encryptKey = "";
    } else {
      if (!Objects.equals(param.getType(), "UNENCRYPTED")
          && !Objects.equals(param.getType(), "org.apache.tsfile.encrypt.UNENCRYPTED")) {
        String encryptLevel = "2";
        String encryptType = param.getType();
        String encryptKey =
            EncryptUtils.getKeyStr(
                IEncryptor.getEncryptor(param.getType(), param.getKey())
                    .encrypt(EncryptUtils.getEncryptParameter(param).getKey()));
        setEncryptParam(encryptLevel, encryptType, encryptKey);
      } else {
        setEncryptParam("0", "org.apache.tsfile.encrypt.UNENCRYPTED", null);
      }
    }
    this.encryptParameter = param;
  }

  public EncryptParameter getEncryptParameter() {
    return encryptParameter;
  }

  protected void markExistingFileStarted(boolean hasEncryptionHeader) {
    fileStarted = true;
    encryptionHeaderWritten = hasEncryptionHeader;
  }

  public void writeEncryptionHeaderIfNecessary() throws IOException {
    if (encryptParameter == null || !encryptParameter.isTdePageAead() || encryptionHeaderWritten) {
      return;
    }
    long baseHeaderSize = MAGIC_STRING_BYTES.length + Byte.BYTES;
    if (!fileStarted || out.getPosition() != baseHeaderSize) {
      throw new IOException(Messages.get("error.write.encryption_header_must_precede_data"));
    }
    if (!newFileContextClaimed) {
      encryptParameter.claimForNewFile();
      newFileContextClaimed = true;
    }
    FileEncryptionHeader.serialize(encryptParameter, out.wrapAsStream());
    // Make the header visible to readers without a separate durability synchronization.
    out.flush();
    encryptionHeaderWritten = true;
  }

  /** Add a custom property to the TsFile metadata. */
  public void addTsFileProperty(String key, byte[] value) {
    tsFileProperties.put(key, value);
  }

  public void addFlushListener(FlushChunkMetadataListener listener) {
    flushListeners.add(listener);
  }

  /**
   * Writes a packed page buffer to the output stream. This overload counts the whole buffer,
   * including page headers and statistics, because it does not receive the compressed page-body
   * size separately. Use the overload with an explicit page-body size for an accurate count.
   *
   * @param bytes - data of several pages which has been packed
   * @throws IOException if an I/O error occurs.
   */
  public void writeBytesToStream(PublicBAOS bytes) throws IOException {
    writeBytesToStream(bytes, bytes.size());
  }

  /**
   * Writes packed page bytes and adds the caller-supplied compressed page-body byte count.
   *
   * @param bytes packed pages to write
   * @param pageDataBytes compressed page-body bytes within {@code bytes}, excluding page headers
   *     and page statistics
   * @throws IOException if an I/O error occurs.
   */
  public void writeBytesToStream(PublicBAOS bytes, long pageDataBytes) throws IOException {
    writeEncryptionHeaderIfNecessary();
    bytes.writeTo(out.wrapAsStream());
    writtenPageDataSize += pageDataBytes;
  }

  protected void startFile() throws IOException {
    out.write(MAGIC_STRING_BYTES);
    out.write(VERSION_NUMBER_BYTE);
    fileStarted = true;
    registerInterpretationProperties();
    writeEncryptionHeaderIfNecessary();
  }

  /**
   * Record writer options that change how readers must interpret the file. Called when the file is
   * created and when an existing file is reopened for appending, so the final metadata always
   * reflects the policy this writer ran with.
   */
  protected void registerInterpretationProperties() {
    if (TS_FILE_CONFIG.isAllowNonDecreasingTimestamps()) {
      tsFileProperties.put(
          ALLOW_NON_DECREASING_TIMESTAMPS_PROPERTY, "true".getBytes(TSFileConfig.STRING_CHARSET));
    }
  }

  public int startChunkGroup(IDeviceID deviceId) throws IOException {
    writeEncryptionHeaderIfNecessary();
    updateTableSize(deviceId);
    this.currentChunkGroupDeviceId = deviceId;
    if (logger.isDebugEnabled()) {
      logger.debug(Messages.get("log.write.start_chunk_group"), deviceId, out.getPosition());
    }
    chunkMetadataList = new ArrayList<>();
    ChunkGroupHeader chunkGroupHeader = new ChunkGroupHeader(currentChunkGroupDeviceId);
    return chunkGroupHeader.serializeTo(out.wrapAsStream());
  }

  /**
   * end chunk and write some log. If there is no data in the chunk group, nothing will be flushed.
   */
  public void endChunkGroup() throws IOException {
    if (currentChunkGroupDeviceId == null || chunkMetadataList.isEmpty()) {
      return;
    }

    ChunkGroupMetadata chunkGroupMetadata =
        new ChunkGroupMetadata(currentChunkGroupDeviceId, chunkMetadataList);
    if (generateTableSchema) {
      getSchema().updateTableSchema(chunkGroupMetadata);
    }
    chunkGroupMetadataList.add(chunkGroupMetadata);
    currentChunkGroupDeviceId = null;
    chunkMetadataList = null;
    out.flush();
  }

  /**
   * For TsFileReWriteTool / UpgradeTool. Use this method to determine if needs to start a
   * ChunkGroup.
   *
   * @return isWritingChunkGroup
   */
  public boolean isWritingChunkGroup() {
    return currentChunkGroupDeviceId != null;
  }

  /**
   * start a {@linkplain ChunkMetadata ChunkMetaData}.
   *
   * @param measurementId - measurementId of this time series
   * @param compressionCodecName - compression name of this time series
   * @param tsDataType - data type
   * @param statistics - Chunk statistics
   * @param dataSize - the serialized size of all pages
   * @param mask - 0x80 for time chunk, 0x40 for value chunk, 0x00 for common chunk
   * @throws IOException if I/O error occurs
   */
  public void startFlushChunk(
      String measurementId,
      CompressionType compressionCodecName,
      TSDataType tsDataType,
      TSEncoding encodingType,
      Statistics<? extends Serializable> statistics,
      int dataSize,
      int numOfPages,
      int mask)
      throws IOException {
    startFlushChunk(
        measurementId,
        compressionCodecName,
        tsDataType,
        encodingType,
        statistics,
        dataSize,
        numOfPages,
        mask,
        -1,
        null);
  }

  public void startFlushChunk(
      String measurementId,
      CompressionType compressionCodecName,
      TSDataType tsDataType,
      TSEncoding encodingType,
      Statistics<? extends Serializable> statistics,
      int dataSize,
      int numOfPages,
      int mask,
      long chunkOrdinal,
      EncryptParameter chunkEncryptParameter)
      throws IOException {
    startFlushChunk(
        measurementId,
        compressionCodecName,
        tsDataType,
        encodingType,
        statistics,
        dataSize,
        numOfPages,
        mask,
        chunkOrdinal,
        chunkEncryptParameter,
        false);
  }

  public void startFlushChunk(
      String measurementId,
      CompressionType compressionCodecName,
      TSDataType tsDataType,
      TSEncoding encodingType,
      Statistics<? extends Serializable> statistics,
      int dataSize,
      int numOfPages,
      int mask,
      long chunkOrdinal,
      EncryptParameter chunkEncryptParameter,
      boolean alwaysStorePageStatistics)
      throws IOException {

    boolean pageAead = encryptParameter != null && encryptParameter.isTdePageAead();
    if (pageAead != (chunkOrdinal >= 0)) {
      throw new IOException(Messages.get("error.write.invalid_chunk_ordinal"));
    }
    if (pageAead && !encryptParameter.sharesPageAeadFileContext(chunkEncryptParameter)) {
      throw new IOException(Messages.get("error.write.encrypted_chunk_context_mismatch"));
    }

    writeEncryptionHeaderIfNecessary();

    currentChunkMetadata =
        new ChunkMetadata(
            measurementId,
            tsDataType,
            encodingType,
            compressionCodecName,
            out.getPosition(),
            statistics);
    currentChunkMetadata.setMask((byte) mask);

    ChunkHeader header =
        new ChunkHeader(
            measurementId,
            dataSize,
            tsDataType,
            compressionCodecName,
            encodingType,
            numOfPages,
            mask,
            chunkOrdinal);
    if (alwaysStorePageStatistics) {
      // Recovery can read the aligned statistics policy from the time page even in a one-page
      // chunk.
      header.setChunkType((byte) (MetaMarker.CHUNK_HEADER | mask));
    }
    writeChunkHeader(header);
  }

  /** Write a whole chunk in another file into this file. Providing fast merge for IoTDB. */
  public void writeChunk(Chunk chunk, ChunkMetadata chunkMetadata) throws IOException {
    writeEncryptionHeaderIfNecessary();
    validateChunkEncryptionContext(chunk);
    ChunkHeader chunkHeader = chunk.getHeader();
    currentChunkMetadata =
        new ChunkMetadata(
            chunkHeader.getMeasurementID(),
            chunkHeader.getDataType(),
            chunkHeader.getEncodingType(),
            chunkHeader.getCompressionType(),
            out.getPosition(),
            chunkMetadata.getStatistics());
    currentChunkMetadata.setMask(chunkMetadata.getMask());
    writeChunkHeader(chunkHeader);
    out.write(chunk.getData());
    endCurrentChunk();
    if (logger.isDebugEnabled()) {
      logger.debug(
          Messages.get("log.write.end_flush_chunk"),
          chunkHeader.getMeasurementID(),
          chunkMetadata.getNumOfPoints());
    }
  }

  /** Write an empty value chunk into file directly. Only used for aligned timeseries. */
  public void writeEmptyValueChunk(
      String measurementId,
      CompressionType compressionType,
      TSDataType tsDataType,
      TSEncoding encodingType,
      Statistics<? extends Serializable> statistics)
      throws IOException {
    writeEncryptionHeaderIfNecessary();
    currentChunkMetadata =
        new ChunkMetadata(
            measurementId,
            tsDataType,
            encodingType,
            compressionType,
            out.getPosition(),
            statistics);
    currentChunkMetadata.setMask(TsFileConstant.VALUE_COLUMN_MASK);
    ChunkHeader emptyChunkHeader =
        new ChunkHeader(
            measurementId,
            0,
            tsDataType,
            compressionType,
            encodingType,
            0,
            TsFileConstant.VALUE_COLUMN_MASK,
            encryptParameter != null && encryptParameter.isTdePageAead()
                ? encryptParameter.nextChunkOrdinal()
                : -1);
    writeChunkHeader(emptyChunkHeader);
    endCurrentChunk();
  }

  public void writeChunk(Chunk chunk) throws IOException {
    writeEncryptionHeaderIfNecessary();
    validateChunkEncryptionContext(chunk);
    ChunkHeader chunkHeader = chunk.getHeader();
    currentChunkMetadata =
        new ChunkMetadata(
            chunkHeader.getMeasurementID(),
            chunkHeader.getDataType(),
            chunkHeader.getEncodingType(),
            chunkHeader.getCompressionType(),
            out.getPosition(),
            chunk.getChunkStatistic());
    currentChunkMetadata.setMask(
        (byte)
            (chunkHeader.getChunkType()
                & (TsFileConstant.TIME_COLUMN_MASK | TsFileConstant.VALUE_COLUMN_MASK)));
    writeChunkHeader(chunkHeader);
    out.write(chunk.getData());
    endCurrentChunk();
  }

  private void writeChunkHeader(ChunkHeader header) throws IOException {
    byte[] authentication =
        encryptParameter != null && encryptParameter.isTdePageAead()
            ? encryptParameter.authenticateChunk(out.getPosition(), header.getChunkOrdinal())
            : null;
    header.serializeTo(out.wrapAsStream(), authentication);
  }

  /** end chunk and write some log. */
  public void endCurrentChunk() {
    this.currentChunkMetadataSize += currentChunkMetadata.getRetainedSizeInBytes();
    chunkMetadataCount++;
    if (recordTablePointCount
        && currentChunkGroupDeviceId != null
        && schema.getTableSchemaMap().containsKey(currentChunkGroupDeviceId.getTableName())
        && (currentChunkMetadata.getMask() & TsFileConstant.TIME_COLUMN_MASK) == 0) {
      tablePointCountMap.merge(
          currentChunkGroupDeviceId.getTableName(),
          currentChunkMetadata.getNumOfPoints(),
          Long::sum);
    }
    chunkMetadataList.add(currentChunkMetadata);
    currentChunkMetadata = null;
  }

  /**
   * write {@linkplain TsFileMetadata TSFileMetaData} to output stream and close it.
   *
   * @throws IOException if I/O error occurs
   */
  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  public void endFile() throws IOException {
    if (!canWrite) {
      return;
    }
    writeEncryptionHeaderIfNecessary();
    updateTableSize(null);

    checkInMemoryPathCount();
    readChunkMetadataAndConstructIndexTree();

    long footerIndex = out.getPosition();
    if (logger.isDebugEnabled()) {
      logger.debug(Messages.get("log.write.start_flush_footer"), footerIndex);
    }

    // write magic string
    out.write(MAGIC_STRING_BYTES);

    // flush page cache data to disk
    out.force();
    // close file
    try {
      out.close();
    } finally {
      closeOwnedEncryptParameter();
    }

    if (resourceLogger.isDebugEnabled() && file != null) {
      resourceLogger.debug("{} writer is closed.", file.getName());
    }
    if (file != null) {
      File chunkMetadataFile = new File(file.getAbsolutePath() + CHUNK_METADATA_TEMP_FILE_SUFFIX);
      if (chunkMetadataFile.exists()) {
        FileUtils.delete(chunkMetadataFile);
      }
    }
    canWrite = false;
  }

  private void checkInMemoryPathCount() {
    for (ChunkGroupMetadata chunkGroupMetadata : chunkGroupMetadataList) {
      pathCount += chunkGroupMetadata.getChunkMetadataList().size();
    }
  }

  private void readChunkMetadataAndConstructIndexTree() throws IOException {
    if (tempOutput != null) {
      tempOutput.close();
    }
    long metaOffset = out.getPosition();

    // serialize the SEPARATOR of MetaData
    ReadWriteIOUtils.write(MetaMarker.SEPARATOR, out.wrapAsStream());

    TSMIterator tsmIterator = getTSMIterator();
    Map<IDeviceID, MetadataIndexNode> deviceMetadataIndexMap = new TreeMap<>();
    Queue<MetadataIndexNode> measurementMetadataIndexQueue = new ArrayDeque<>();
    String prevTableName = null;
    long prevTableMetadataStartOffset = metaOffset;
    IDeviceID currentDevice = null;
    IDeviceID prevDevice = null;
    Path currentPath = null;
    MetadataIndexNode currentIndexNode =
        new MetadataIndexNode(MetadataIndexNodeType.LEAF_MEASUREMENT);
    int seriesIdxForCurrDevice = 0;
    BloomFilter filter =
        BloomFilter.getEmptyBloomFilter(
            TSFileDescriptor.getInstance().getConfig().getBloomFilterErrorRate(), pathCount);

    while (tsmIterator.hasNext()) {
      // read in all chunk metadata of one series
      // construct the timeseries metadata for this series
      Pair<Path, TimeseriesMetadata> timeseriesMetadataPair = tsmIterator.next();
      TimeseriesMetadata timeseriesMetadata = timeseriesMetadataPair.right;
      currentPath = timeseriesMetadataPair.left;

      // build bloom filter
      filter.add(currentPath);
      // construct the index tree node for the series
      currentDevice = currentPath.getIDeviceID();
      boolean isTableModel = schema.getTableSchemaMap().containsKey(currentDevice.getTableName());
      String currentTableName = isTableModel ? currentDevice.getTableName() : null;
      if (prevDevice == null && currentTableName != null) {
        prevTableName = currentTableName;
      }
      if (!currentDevice.equals(prevDevice)) {
        if (prevDevice != null) {
          addCurrentIndexNodeToQueue(currentIndexNode, measurementMetadataIndexQueue, out);
          deviceMetadataIndexMap.put(
              prevDevice,
              generateRootNode(
                  measurementMetadataIndexQueue, out, MetadataIndexNodeType.INTERNAL_MEASUREMENT));
          currentIndexNode = new MetadataIndexNode(MetadataIndexNodeType.LEAF_MEASUREMENT);
          if (!Objects.equals(currentTableName, prevTableName)) {
            if (prevTableName != null) {
              long currentTableSize = out.getPosition() - prevTableMetadataStartOffset;
              tableSizeMap.compute(
                  prevTableName, (k, v) -> v == null ? currentTableSize : v + currentTableSize);
            }
            prevTableName = currentTableName;
            prevTableMetadataStartOffset = out.getPosition();
          }
        }
        measurementMetadataIndexQueue = new ArrayDeque<>();
        seriesIdxForCurrDevice = 0;
      }

      if (seriesIdxForCurrDevice % TS_FILE_CONFIG.getMaxDegreeOfIndexNode() == 0) {
        if (currentIndexNode.isFull()) {
          addCurrentIndexNodeToQueue(currentIndexNode, measurementMetadataIndexQueue, out);
          currentIndexNode = new MetadataIndexNode(MetadataIndexNodeType.LEAF_MEASUREMENT);
        }
        if (timeseriesMetadata.getTsDataType() != TSDataType.VECTOR) {
          currentIndexNode.addEntry(
              new MeasurementMetadataIndexEntry(currentPath.getMeasurement(), out.getPosition()));
        } else {
          currentIndexNode.addEntry(new MeasurementMetadataIndexEntry("", out.getPosition()));
        }
      }

      prevDevice = currentDevice;
      seriesIdxForCurrDevice++;
      // serialize the timeseries metadata to file
      timeseriesMetadata.serializeTo(out.wrapAsStream());
    }

    addCurrentIndexNodeToQueue(currentIndexNode, measurementMetadataIndexQueue, out);
    if (prevDevice != null) {
      deviceMetadataIndexMap.put(
          prevDevice,
          generateRootNode(
              measurementMetadataIndexQueue, out, MetadataIndexNodeType.INTERNAL_MEASUREMENT));
      prevTableName =
          schema.getTableSchemaMap().containsKey(prevDevice.getTableName())
              ? prevDevice.getTableName()
              : null;
      if (prevTableName != null) {
        long currentTableSize = out.getPosition() - prevTableMetadataStartOffset;
        tableSizeMap.compute(
            prevTableName, (k, v) -> v == null ? currentTableSize : v + currentTableSize);
      }
    }

    Map<String, Map<IDeviceID, MetadataIndexNode>> tableDeviceNodesMap =
        splitDeviceByTable(deviceMetadataIndexMap);

    // build an index root for each table
    Map<String, MetadataIndexNode> tableNodesMap = new TreeMap<>();
    for (Entry<String, Map<IDeviceID, MetadataIndexNode>> entry : tableDeviceNodesMap.entrySet()) {
      long tableDeviceMetadataNodeStartOffset = out.getPosition();
      tableNodesMap.put(entry.getKey(), checkAndBuildLevelIndex(entry.getValue(), out));
      long tableDeviceMetadataNodeSize = out.getPosition() - tableDeviceMetadataNodeStartOffset;
      if (schema.getTableSchemaMap().containsKey(entry.getKey())) {
        tableSizeMap.compute(
            entry.getKey(),
            (k, v) -> v == null ? tableDeviceMetadataNodeSize : v + tableDeviceMetadataNodeSize);
      }
    }

    TsFileMetadata tsFileMetadata = new TsFileMetadata();
    tsFileMetadata.setTableMetadataIndexNodeMap(tableNodesMap);
    tsFileMetadata.setTableSchemaMap(schema.getTableSchemaMap());
    tsFileMetadata.setMetaOffset(metaOffset);
    tsFileMetadata.setBloomFilter(filter);
    tsFileProperties.forEach(tsFileMetadata::addProperty);
    if (recordTablePointCount) {
      tablePointCountMap.forEach(
          (tableName, pointCount) ->
              tsFileMetadata.addProperty(
                  TABLE_POINT_COUNT_PROPERTY_PREFIX + tableName,
                  BytesUtils.longToBytes(pointCount)));
    }
    tsFileMetadata.addProperty("encryptLevel", encryptLevel.getBytes(TSFileConfig.STRING_CHARSET));
    tsFileMetadata.addProperty("encryptType", encryptType.getBytes(TSFileConfig.STRING_CHARSET));
    tsFileMetadata.addProperty(
        "encryptKey", encryptKey == null ? null : encryptKey.getBytes(TSFileConfig.STRING_CHARSET));

    int size = tsFileMetadata.serializeTo(out.wrapAsStream());

    // write TsFileMetaData size
    ReadWriteIOUtils.write(size, out.wrapAsStream());
  }

  protected TSMIterator getTSMIterator() throws IOException {
    return hasChunkMetadataInDisk
        ? TSMIterator.getTSMIteratorInDisk(
            chunkMetadataTempFile, chunkGroupMetadataList, endPosInCMTForDevice)
        : TSMIterator.getTSMIteratorInMemory(chunkGroupMetadataList);
  }

  /**
   * get the length of normal OutputStream.
   *
   * @return - length of normal OutputStream
   * @throws IOException if I/O error occurs
   */
  public long getPos() throws IOException {
    return out.getPosition();
  }

  /**
   * Returns the page-data byte count accumulated for pages encoded by chunk writers during flush.
   * Chunks copied through {@code writeChunk} are not included. The one-argument {@code
   * writeBytesToStream} overload counts the complete packed buffer, including page headers and page
   * statistics, so its contribution is approximate.
   */
  public long getWrittenPageDataSize() {
    return writtenPageDataSize;
  }

  // device -> ChunkMetadataList
  public Map<IDeviceID, List<ChunkMetadata>> getDeviceChunkMetadataMap() {
    Map<IDeviceID, List<ChunkMetadata>> deviceChunkMetadataMap = new HashMap<>();

    for (ChunkGroupMetadata chunkGroupMetadata : chunkGroupMetadataList) {
      deviceChunkMetadataMap
          .computeIfAbsent(chunkGroupMetadata.getDevice(), k -> new ArrayList<>())
          .addAll(chunkGroupMetadata.getChunkMetadataList());
    }
    return deviceChunkMetadataMap;
  }

  public boolean canWrite() {
    return canWrite;
  }

  public void mark() throws IOException {
    markedPosition = getPos();
    markedPageDataSize = writtenPageDataSize;
  }

  public void reset() throws IOException {
    out.truncate(markedPosition);
    writtenPageDataSize = markedPageDataSize;
  }

  /**
   * close the outputStream or file channel without writing FileMetadata. This is just used for
   * Testing.
   */
  public void close() throws IOException {
    canWrite = false;
    try {
      out.close();
      if (tempOutput != null) {
        this.tempOutput.close();
      }
    } finally {
      closeOwnedEncryptParameter();
    }
  }

  void writeSeparatorMaskForTest() throws IOException {
    out.write(new byte[] {MetaMarker.SEPARATOR});
  }

  void writeChunkGroupMarkerForTest() throws IOException {
    out.write(new byte[] {MetaMarker.CHUNK_GROUP_HEADER});
  }

  public File getFile() {
    return file;
  }

  public void setFile(File file) {
    this.file = file;
  }

  public void writePlanIndices() throws IOException {
    writeEncryptionHeaderIfNecessary();
    ReadWriteIOUtils.write(MetaMarker.OPERATION_INDEX_RANGE, out.wrapAsStream());
    ReadWriteIOUtils.write(minPlanIndex, out.wrapAsStream());
    ReadWriteIOUtils.write(maxPlanIndex, out.wrapAsStream());
    out.flush();
  }

  private void validateChunkEncryptionContext(Chunk chunk) throws IOException {
    EncryptParameter sourceParameter = chunk.getEncryptParam();
    boolean targetUsesPageAead = encryptParameter != null && encryptParameter.isTdePageAead();
    boolean sourceUsesPageAead = sourceParameter != null && sourceParameter.isTdePageAead();
    if (!targetUsesPageAead && !sourceUsesPageAead) {
      if (chunk.getHeader().getChunkOrdinal() >= 0) {
        throw new IOException(Messages.get("error.write.unencrypted_chunk_has_ordinal"));
      }
      return;
    }
    throw new IOException(Messages.get("error.write.encrypted_chunk_copy_unsupported"));
  }

  public void truncate(long offset) throws IOException {
    out.truncate(offset);
  }

  /**
   * this function is only for Test.
   *
   * @return TsFileOutput
   */
  public TsFileOutput getIOWriterOut() {
    return out;
  }

  /**
   * This method should be called before flushing chunk group metadata list, otherwise, it will
   * return null.
   */
  public List<ChunkMetadata> getChunkMetadataListOfCurrentDeviceInMemory() {
    return chunkMetadataList;
  }

  /**
   * this function is for Upgrade Tool and Split Tool.
   *
   * @return DeviceTimeseriesMetadataMap
   */
  public Map<IDeviceID, List<TimeseriesMetadata>> getDeviceTimeseriesMetadataMap() {
    Map<IDeviceID, List<TimeseriesMetadata>> deviceTimeseriesMetadataMap = new TreeMap<>();
    Map<IDeviceID, Map<String, List<IChunkMetadata>>> chunkMetadataMap = new TreeMap<>();
    for (ChunkGroupMetadata chunkGroupMetadata : chunkGroupMetadataList) {
      for (ChunkMetadata chunkMetadata : chunkGroupMetadata.getChunkMetadataList()) {
        chunkMetadataMap
            .computeIfAbsent(chunkGroupMetadata.getDevice(), x -> new TreeMap<>())
            .computeIfAbsent(chunkMetadata.getMeasurementUid(), x -> new ArrayList<>())
            .add(chunkMetadata);
      }
    }
    for (IDeviceID device : chunkMetadataMap.keySet()) {
      Map<String, List<IChunkMetadata>> seriesToChunkMetadataMap = chunkMetadataMap.get(device);
      for (Map.Entry<String, List<IChunkMetadata>> entry : seriesToChunkMetadataMap.entrySet()) {
        try {
          deviceTimeseriesMetadataMap
              .computeIfAbsent(device, x -> new ArrayList<>())
              .add(TSMIterator.constructOneTimeseriesMetadata(entry.getKey(), entry.getValue()));
        } catch (IOException e) {
          logger.error(Messages.get("log.write.tsm_device_metadata_error"), e);
          return null;
        }
      }
    }

    return deviceTimeseriesMetadataMap;
  }

  public long getMinPlanIndex() {
    return minPlanIndex;
  }

  public void setMinPlanIndex(long minPlanIndex) {
    this.minPlanIndex = minPlanIndex;
  }

  public long getMaxPlanIndex() {
    return maxPlanIndex;
  }

  public void setMaxPlanIndex(long maxPlanIndex) {
    this.maxPlanIndex = maxPlanIndex;
  }

  public long getMaxMetadataSize() {
    return maxMetadataSize;
  }

  /**
   * Set the max memory size of chunk metadata. Note that the new size may be larger than current
   * chunk metadata size, so caller would better call {@link #checkMetadataSizeAndMayFlush()} after
   * this to avoid violating memory control.
   */
  public void setMaxMetadataSize(long maxMetadataSize) {
    this.maxMetadataSize = maxMetadataSize;
  }

  /**
   * Check if the size of chunk metadata in memory is greater than the given threshold. If so, the
   * chunk metadata will be written to a temp files. <b>Notice! If you are writing a aligned device
   * in row, you should make sure all data of current writing device has been written before this
   * method is called. For writing not aligned series or writing aligned series in column, you
   * should make sure that all data of one series is written before you call this function.</b>
   *
   * @throws IOException
   */
  public int checkMetadataSizeAndMayFlush() throws IOException {
    // This function should be called after all data of an aligned device has been written
    if (currentChunkMetadataSize > maxMetadataSize) {
      try {
        if (logger.isDebugEnabled()) {
          logger.debug(
              Messages.get("log.write.flush_chunk_metadata"),
              currentChunkMetadataSize,
              chunkMetadataCount,
              currentChunkMetadataSize / chunkMetadataCount);
        }
        return sortAndFlushChunkMetadata();
      } catch (IOException e) {
        logger.error(Messages.get("log.write.flush_metadata_exception"), file, e);
        throw e;
      }
    } else {
      return 0;
    }
  }

  /**
   * Sort the chunk metadata by the lexicographical order and the start time of the chunk, then
   * flush them to a temp file.
   *
   * @throws IOException
   */
  protected int sortAndFlushChunkMetadata() throws IOException {
    int writtenSize = 0;
    // group by series
    final Iterable<Pair<Path, List<IChunkMetadata>>> sortedChunkMetadataList =
        TSMIterator.sortChunkMetadata(
            chunkGroupMetadataList, currentChunkGroupDeviceId, chunkMetadataList);
    if (tempOutput == null) {
      tempOutput = new LocalTsFileOutput(new FileOutputStream(chunkMetadataTempFile));
    }
    hasChunkMetadataInDisk = true;

    // This list is the same as sortedChunkMetadataList, but Path is replaced by Pair<IDeviceID,
    // String>
    final List<Pair<Pair<IDeviceID, String>, List<IChunkMetadata>>>
        sortedChunkMetadataListForCallBack = new ArrayList<>();

    for (Pair<Path, List<IChunkMetadata>> pair : sortedChunkMetadataList) {
      final Path seriesPath = pair.left;
      final boolean isNewPath = !seriesPath.equals(lastSerializePath);
      if (isNewPath) {
        // record the count of path to construct bloom filter later
        pathCount++;
      }
      final List<IChunkMetadata> iChunkMetadataList = pair.right;
      writtenSize += writeChunkMetadataToTempFile(iChunkMetadataList, seriesPath, isNewPath);
      lastSerializePath = seriesPath;
      sortedChunkMetadataListForCallBack.add(
          new Pair<>(
              new Pair<>(seriesPath.getIDeviceID(), seriesPath.getMeasurement()),
              iChunkMetadataList));
      logger.debug(Messages.get("log.write.flushing_series"), seriesPath);
    }

    // notify the listeners
    for (final FlushChunkMetadataListener listener : flushListeners) {
      listener.onFlush(sortedChunkMetadataListForCallBack);
    }

    // clear the cache metadata to release the memory
    chunkGroupMetadataList.clear();
    if (chunkMetadataList != null) {
      chunkMetadataList.clear();
    }
    chunkMetadataCount = 0;
    currentChunkMetadataSize = 0;
    return writtenSize;
  }

  private int writeChunkMetadataToTempFile(
      List<IChunkMetadata> iChunkMetadataList, Path seriesPath, boolean isNewPath)
      throws IOException {
    int writtenSize = 0;
    // [DeviceId] measurementId datatype size chunkMetadataBuffer
    if (lastSerializePath == null
        || !seriesPath.getIDeviceID().equals(lastSerializePath.getIDeviceID())) {
      // mark the end position of last device
      endPosInCMTForDevice.add(tempOutput.getPosition());
      // serialize the device
      // for each device, we only serialize it once, in order to save io
      writtenSize += seriesPath.getIDeviceID().serialize(tempOutput.wrapAsStream());
    }
    if (isNewPath && !iChunkMetadataList.isEmpty()) {
      // serialize the public info of this measurement
      writtenSize +=
          ReadWriteIOUtils.writeVar(seriesPath.getMeasurement(), tempOutput.wrapAsStream());
      writtenSize +=
          ReadWriteIOUtils.write(
              iChunkMetadataList.get(0).getDataType(), tempOutput.wrapAsStream());
      writtenSize +=
          ReadWriteIOUtils.write(iChunkMetadataList.get(0).getMask(), tempOutput.wrapAsStream());
    }
    PublicBAOS buffer = new PublicBAOS();
    int totalSize = 0;
    for (IChunkMetadata chunkMetadata : iChunkMetadataList) {
      totalSize +=
          ReadWriteIOUtils.write(
              chunkMetadata.getStatistics().isFirstLastValueInWriteOrder() ? (byte) 1 : (byte) 0,
              buffer);
      totalSize += chunkMetadata.serializeTo(buffer, true);
    }
    writtenSize += ReadWriteIOUtils.write(totalSize, tempOutput.wrapAsStream());
    buffer.writeTo(tempOutput);
    writtenSize += buffer.size();
    return writtenSize;
  }

  public List<ChunkGroupMetadata> getChunkGroupMetadataList() {
    return chunkGroupMetadataList;
  }

  public void flush() throws IOException {
    out.flush();
  }

  public TsFileOutput getTsFileOutput() {
    return this.out;
  }

  public Schema getSchema() {
    return schema;
  }

  public void setSchema(Schema schema) {
    this.schema = schema;
  }

  public boolean isGenerateTableSchema() {
    return generateTableSchema;
  }

  public void setGenerateTableSchema(boolean generateTableSchema) {
    this.generateTableSchema = generateTableSchema;
  }

  public Map<String, Long> getTableSizeMap() {
    return tableSizeMap;
  }

  private void updateTableSize(IDeviceID currentStartChunkGroupDeviceId) throws IOException {
    long currentPosition = out.getPosition();
    // endFile
    boolean endFile = currentStartChunkGroupDeviceId == null;
    if (endFile
        || (schema.getTableSchemaMap().containsKey(currentStartChunkGroupDeviceId.getTableName())
            && !currentStartChunkGroupDeviceId.getTableName().equals(currentTable))) {
      if (currentTable != null) {
        long size = currentPosition - currentTableStartOffset;
        tableSizeMap.compute(currentTable, (k, v) -> (v == null ? size : v + size));
      }
      currentTableStartOffset = currentPosition;
      currentTable =
          currentStartChunkGroupDeviceId == null
              ? null
              : currentStartChunkGroupDeviceId.getTableName();
    }
  }
}
