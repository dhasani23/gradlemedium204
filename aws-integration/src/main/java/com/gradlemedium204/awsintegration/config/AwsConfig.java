package com.gradlemedium204.awsintegration.config;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Main AWS configuration class that sets up AWS clients and credentials.
 * This class provides the core configuration beans needed for AWS service
 * interactions, including credentials and client configurations.
 *
 * @since 1.0.0
 */
@Configuration
public class AwsConfig {

    private final AwsProperties awsProperties;

    /**
     * Constructor with required dependencies.
     *
     * @param awsProperties AWS configuration properties
     */
    @Autowired
    public AwsConfig(AwsProperties awsProperties) {
        this.awsProperties = awsProperties;
    }

    /**
     * Configures AWS credentials using the provided access and secret keys.
     * These credentials are used for authenticating with AWS services.
     *
     * @return AwsCredentials object containing authentication information
     */
    @Bean
    public AwsCredentials awsCredentials() {
        // Create and return AWS credentials using properties
        return AwsBasicCredentials.create(
                awsProperties.getAccessKey(),
                awsProperties.getSecretKey()
        );
    }

    /**
     * Configures AWS credentials provider that supplies credentials to AWS clients.
     * This provider wraps the basic credentials in a provider interface that
     * AWS clients can use to retrieve authentication information.
     *
     * @return AwsCredentialsProvider for AWS service clients
     */
    @Bean
    public AwsCredentialsProvider awsCredentialsProvider() {
        // Create credentials provider that will supply the credentials to AWS clients
        return StaticCredentialsProvider.create(awsCredentials());
    }

    /**
     * Configures client configuration with connection and socket timeout settings.
     * This configuration is applied to all AWS clients to ensure consistent
     * timeout behavior across all service interactions.
     *
     * @return ClientOverrideConfiguration containing AWS client configuration settings
     */
    @Bean
    public ClientOverrideConfiguration clientOverrideConfiguration() {
        ClientOverrideConfiguration.Builder builder = ClientOverrideConfiguration.builder();
        
        // Set timeout values from properties
        if (awsProperties.getConnectionTimeout() > 0) {
            builder.apiCallTimeout(Duration.ofMillis(awsProperties.getConnectionTimeout()));
        }
        
        if (awsProperties.getSocketTimeout() > 0) {
            builder.apiCallAttemptTimeout(Duration.ofMillis(awsProperties.getSocketTimeout()));
        }
        
        // TODO: Add proxy configuration support if needed
        // TODO: Consider adding retry policy configuration
        
        return builder.build();
    }
    
    /**
     * Configures the HTTP client used by AWS SDK v2 clients
     * 
     * @return SdkHttpClient for AWS service clients
     */
    @Bean
    public SdkHttpClient httpClient() {
        ApacheHttpClient.Builder builder = ApacheHttpClient.builder();
        
        if (awsProperties.getConnectionTimeout() > 0) {
            builder.connectionTimeout(Duration.ofMillis(awsProperties.getConnectionTimeout()));
        }
        
        if (awsProperties.getSocketTimeout() > 0) {
            builder.socketTimeout(Duration.ofMillis(awsProperties.getSocketTimeout()));
        }
        
        return builder.build();
    }
    
    // FIXME: Consider adding a way to use environment credentials for EC2/ECS deployments
    // FIXME: Add support for assuming IAM roles when needed
}