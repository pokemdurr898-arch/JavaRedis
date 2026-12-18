package com.javaredis.storage;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class StoreTest {
 @Test void storesStringsAndIncrementsAtomically(){Store s=new Store();s.set("counter","0");assertEquals(1,s.incrBy("counter",1));assertEquals("1",s.get("counter"));}
 @Test void enforcesTypes(){Store s=new Store();s.push("items",true,"x");assertThrows(IllegalArgumentException.class,()->s.get("items"));}
 @Test void handlesExpirationAndPersistence(){Store s=new Store();s.set("key","value");assertTrue(s.expireAt("key",System.currentTimeMillis()+1500));assertTrue(s.ttl("key")>=0);assertTrue(s.persist("key"));assertEquals(-1,s.ttl("key"));}
 @Test void listAndHashOperationsWork(){Store s=new Store();s.push("l",true,"a","b");assertEquals("b",s.pop("l",true));assertEquals(1,s.llen("l"));assertEquals(1,s.hset("h","field","value"));assertEquals("value",s.hget("h","field"));}
}
