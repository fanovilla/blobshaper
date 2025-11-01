package org.example;

import com.azure.core.http.HttpClient;
import com.azure.core.http.ProxyOptions;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.options.BlobDownloadToFileOptions;
import com.azure.storage.common.ParallelTransferOptions;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.handler.traffic.GlobalTrafficShapingHandler;
import io.netty.resolver.DefaultAddressResolverGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;

public class Main {
    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        // Load connection string from environment variable for security
        final String connectionString = System.getenv("AZURE_STORAGE_CONNECTION_STRING");
        final String containerName = "test";
        final String blobName = "random_100mb.txt";
        final String downloadFilePath = "downloaded_random_100mb.txt";

        logger.info("Starting blob download...");
        final long startTime = System.currentTimeMillis();
        Main mainInstance = new Main();
        mainInstance.downloadBlobToFile(connectionString, containerName, blobName, downloadFilePath);
        final long endTime = System.currentTimeMillis();
        logger.info("Blob download finished.");
        logger.info("Time taken: {} seconds", (endTime - startTime) / 1000.0);
    }

    public boolean downloadBlobToFile(String connectionString, String containerName, String blobName, String downloadFilePath) {
        final ProxyOptions proxyOptions = new ProxyOptions(ProxyOptions.Type.HTTP, new InetSocketAddress("localhost", 3128));
        final NioEventLoopGroup group = new NioEventLoopGroup();
        int writeLimit = 5 * 1024 * 1024; // 5 MB/s ~ 40mbps
        int readLimit = 5 * 1024 * 1024; // 5 MB/s ~ 40mbps
        final GlobalTrafficShapingHandler trafficHandler = new GlobalTrafficShapingHandler(group, writeLimit, readLimit);
        try {
            reactor.netty.http.client.HttpClient nettyHttpClient = reactor.netty.http.client.HttpClient.create()
                    .resolver(DefaultAddressResolverGroup.INSTANCE)
                    .doOnChannelInit((connectionObserver, channel, socketAddress) -> {
                        channel.pipeline().addFirst(group, trafficHandler);
                    });
            HttpClient httpClient = new NettyAsyncHttpClientBuilder(nettyHttpClient)
                    .proxy(proxyOptions)
                    .build();
            BlobServiceClient blobServiceClient = new BlobServiceClientBuilder()
                    .connectionString(connectionString)
                    .httpClient(httpClient)
                    .buildClient();
            BlobContainerClient containerClient = blobServiceClient.getBlobContainerClient(containerName);
            BlobClient blobClient = containerClient.getBlobClient(blobName);
            final ParallelTransferOptions parallelTransferOptions = new ParallelTransferOptions()
                    .setBlockSizeLong(4L * 1024 * 1024)
                    .setMaxConcurrency(4);
            final BlobDownloadToFileOptions options = new BlobDownloadToFileOptions(downloadFilePath)
                    .setParallelTransferOptions(parallelTransferOptions);
            blobClient.downloadToFileWithResponse(options, null, null);
            logger.info("Downloaded blob to: {}", downloadFilePath);
            return true;
        } catch (Exception e) {
            logger.error("Download failed: {}", e.getMessage(), e);
            return false;
        } finally {
            trafficHandler.release();
            group.shutdownGracefully();
        }
    }
}