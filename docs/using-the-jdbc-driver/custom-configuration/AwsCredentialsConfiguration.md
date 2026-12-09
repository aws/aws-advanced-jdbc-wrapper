# AWS Credentials Provider Configuration

### Applicable plugins: IamAuthenticationPlugin, AwsSecretsManagerPlugin, CustomEndpointPlugin, KmsEncryptionPlugin

The `IamAuthenticationPlugin`, `AwsSecretsManagerPlugin`, `CustomEndpointPlugin` and `KmsEncryptionPlugin` require AWS credentials to call AWS services. The IAM, Federated Authentication and Okta plugins also use these credentials to look up the region of an Aurora Global Database endpoint. In the plugin logic, the mechanism to locate your credentials is defined by passing in an `AwsCredentialsProvider` object to the applicable AWS SDK client. By default, an instance of `DefaultCredentialsProvider` will be passed, which locates your credentials using the default credential provider chain described [in this doc](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials.html). If AWS credentials are provided by the `credentials` and `config` files ([Default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html)), then it's possible to specify a profile name using the `awsProfile` configuration parameter. If no profile name is specified, a `[default]` profile is used.

If you would like to use a different `AwsCredentialsProvider` or would like to define your own mechanism for providing AWS credentials, you can do so using the methods defined in the `AwsCredentialsManager` class. To configure the plugins to use your own logic, you can call the `AwsCredentialsManager.setCustomHandler` method, passing in a lambda or `AwsCredentialsProviderHandler` that returns an `AwsCredentialsProvider`.

## Availability
The feature is available since version 1.0.1.

## Sample code
[AwsCredentialsManagerExample.java](../../../examples/AWSDriverExample/src/main/java/software/amazon/AwsCredentialsManagerExample.java)
