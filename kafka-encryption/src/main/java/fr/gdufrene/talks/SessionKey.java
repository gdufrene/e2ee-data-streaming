package fr.gdufrene.talks;

import javax.crypto.SecretKey;

public record SessionKey (String wrapKeyId, String sessionKeyId, byte[] wrapped, SecretKey cipherKey) {

}