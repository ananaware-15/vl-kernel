package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.Test;
import org.mockito.Mockito;

import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.CLIENT_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY;
import static com.tracelink.dnp.sdk.featureflags.LaunchDarklyClientProvider.LD_KEY_PATH;
import static org.mockito.ArgumentMatchers.eq;

public class LaunchDarklyClientProviderTest {
    private final FeatureFlagClientProvider provider = new LaunchDarklyClientProvider();

    @Test
    public void testCreateRx() {
        SecretClientRx secret = Mockito.mock(SecretClientRx.class);
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(LD_KEY))).thenReturn(Single.just(LD_KEY));
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(CLIENT_KEY))).thenReturn(Single.just(CLIENT_KEY));

        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        Mockito.when(context.secret()).thenReturn(secret);

        provider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }

    @Test
    public void testCreate() {
        SecretClient secret = Mockito.mock(SecretClient.class);
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(LD_KEY))).thenReturn(Try.success(LD_KEY));
        Mockito.when(secret.getGlobalSecret(eq(LD_KEY_PATH), eq(CLIENT_KEY))).thenReturn(Try.success(CLIENT_KEY));

        DnpContext context = Mockito.mock(DnpContext.class);
        Mockito.when(context.secret()).thenReturn(secret);

        provider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LaunchDarklyFeatureFlagClient);
    }
}
