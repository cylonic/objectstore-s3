package dev.objectstore.s3

import io.micronaut.http.HttpHeaders
import io.micronaut.http.HttpResponse
import io.micronaut.http.MediaType
import io.micronaut.http.annotation.Controller
import io.micronaut.http.annotation.Get
import io.micronaut.http.annotation.Post
import io.micronaut.http.multipart.StreamingFileUpload
import io.micronaut.http.server.types.files.StreamedFile
import io.micronaut.objectstorage.aws.AwsS3Operations
import io.micronaut.objectstorage.request.UploadRequest
import io.micronaut.scheduling.TaskExecutors
import io.micronaut.scheduling.annotation.ExecuteOn
import software.amazon.awssdk.services.s3.model.ObjectCannedACL
import java.util.*

@Controller("/images")
@ExecuteOn(TaskExecutors.BLOCKING)
class S3Controller(
    private val objectStorage: AwsS3Operations
) {
    @Post(uri = "/stream", consumes = [MediaType.MULTIPART_FORM_DATA])
    fun uploadStream(file: StreamingFileUpload): HttpResponse<*> {
        val key = UUID.randomUUID().toString()
        val request = UploadRequest.fromStreamingFileUpload(file, key)
        val response = objectStorage.upload(request) {
            it.acl(ObjectCannedACL.PUBLIC_READ)
        }
        return HttpResponse.created(response.key)
    }

    @Get(uri = "/{key}")
    fun download(key: String): Optional<HttpResponse<StreamedFile>> {
        return objectStorage.retrieve(key).map { entry ->
                val nativeEntry = entry.nativeEntry
                val mediaType = MediaType.of(nativeEntry.contentType())
                val file = StreamedFile(entry.inputStream, mediaType).attach(entry.key)

                val httpResponse = HttpResponse.ok<StreamedFile>().header(HttpHeaders.ETAG, nativeEntry.eTag())

                file.process(httpResponse)
                httpResponse.body(file)
            }
    }
}