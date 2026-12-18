package com.javaredis.protocol;
import org.junit.jupiter.api.Test;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
class RespTest {
 @Test void parsesArrayOfBulkStrings() throws Exception {
  String wire="*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
  List<byte[]> result=Resp.readCommand(new ByteArrayInputStream(wire.getBytes(StandardCharsets.UTF_8)));
  assertEquals("PING",Resp.text(result.get(0)));assertEquals("hello",Resp.text(result.get(1)));
 }
 @Test void parsesEmptyBulkString() throws Exception {
  String wire="*1\r\n$0\r\n\r\n";
  assertEquals("",Resp.text(Resp.readCommand(new ByteArrayInputStream(wire.getBytes(StandardCharsets.UTF_8))).getFirst()));
 }
 @Test void rejectsTruncatedBulkString() {
  String wire="*1\r\n$4\r\nabc";
  assertThrows(IOException.class,()->Resp.readCommand(new ByteArrayInputStream(wire.getBytes(StandardCharsets.UTF_8))));
 }
}
