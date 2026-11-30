package io.skrastrek.aws.durable.execution

import org.kotlincrypto.hash.sha2.SHA256
import org.kotlincrypto.macs.hmac.sha2.HmacSHA256

/**
 * AWS Signature Version 4 headers for one request, `host` excluded: the HTTP client sets it.
 *
 * [path] and [canonicalQuery] are the URI-encoded forms sent on the wire. Every service but S3 encodes the
 * path a second time in the canonical request.
 */
@OptIn(ExperimentalStdlibApi::class)
internal fun signV4(
    method: String,
    host: String,
    path: String,
    canonicalQuery: String,
    body: String,
    credentials: AwsCredentials,
    region: String,
    service: String,
    amzDate: String,
): Map<String, String> {
    val headers =
        listOfNotNull(
            "host" to host,
            "x-amz-date" to amzDate,
            credentials.sessionToken?.let { "x-amz-security-token" to it },
        )
    val signedHeaders = headers.joinToString(";") { it.first }
    val canonicalRequest =
        listOf(
            method,
            path.split('/').joinToString("/") { uriEncode(it) },
            canonicalQuery,
            headers.joinToString("") { "${it.first}:${it.second.trim()}\n" },
            signedHeaders,
            SHA256().digest(body.encodeToByteArray()).toHexString(),
        ).joinToString("\n")
    val date = amzDate.take(8)
    val scope = "$date/$region/$service/aws4_request"
    val stringToSign = "AWS4-HMAC-SHA256\n$amzDate\n$scope\n${SHA256().digest(canonicalRequest.encodeToByteArray()).toHexString()}"
    val signingKey =
        listOf(date, region, service, "aws4_request")
            .fold("AWS4${credentials.secretAccessKey}".encodeToByteArray()) { key, part -> hmac(key, part) }
    val signature = hmac(signingKey, stringToSign).toHexString()
    return headers.drop(1).toMap() +
        (
            "Authorization" to
                "AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/$scope, SignedHeaders=$signedHeaders, Signature=$signature"
        )
}

private fun hmac(
    key: ByteArray,
    data: String,
): ByteArray = HmacSHA256(key).doFinal(data.encodeToByteArray())

/** RFC 3986 encoding as SigV4 requires: everything but unreserved characters, uppercase hex. */
internal fun uriEncode(value: String): String =
    buildString {
        for (byte in value.encodeToByteArray()) {
            val c = byte.toInt().toChar()
            if (c in 'A'..'Z' || c in 'a'..'z' || c in '0'..'9' || c in "-_.~") {
                append(c)
            } else {
                append('%').append(HEX[(byte.toInt() shr 4) and 0xF]).append(HEX[byte.toInt() and 0xF])
            }
        }
    }

private const val HEX = "0123456789ABCDEF"
