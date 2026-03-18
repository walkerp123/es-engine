package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.exec.ExecutionEngine;
import velox.api.layer1.annotations.Layer1ApiVersion;
import velox.api.layer1.annotations.Layer1ApiVersionValue;
import velox.api.layer1.annotations.Layer1SimpleAttachable;
import velox.api.layer1.annotations.Layer1StrategyName;
import velox.api.layer1.annotations.Layer1TradingStrategy;
import velox.api.layer1.common.Log;
import velox.api.layer1.data.InstrumentInfo;
import velox.api.layer1.simplified.Api;
import velox.api.layer1.simplified.InitialState;
import velox.api.layer1.simplified.NoAutosubscription;
import velox.api.layer1.simplified.Parameter;

/**
 * Analyzer-only addon: runs full signal pipeline without sending any orders.
 */
@Layer1SimpleAttachable
@Layer1TradingStrategy
@Layer1StrategyName("ASD_Analyzer_NO_ORDERS_v12.2.2")
@Layer1ApiVersion(Layer1ApiVersionValue.VERSION1)
@NoAutosubscription
public class AsdAnalyzerAddon extends AsdAddon {

    @Parameter(name = "Analyzer mode", step = 1, minimum = 0, maximum = 1)
    public Boolean ANALYZER_MODE = true;

    private boolean analyzerModeLogged;

    @Override
    public void initialize(String alias, InstrumentInfo info, Api api, InitialState initialState) {
        enforceAnalyzerMode("initialize");
        super.initialize(alias, info, api, initialState);
    }

    @Override
    public void onInterval() {
        enforceAnalyzerMode("interval");
        super.onInterval();
    }

    @Override
    protected ExecutionEngine.Gateway createGateway(Api api, String alias, double tickSize) {
        return new NoopOrderGateway();
    }

    @Override
    protected String logPrefixBase() {
        return "[ASD][" + getClass().getSimpleName() + "#" + instanceId() + "][ANALYZER][NO ORDERS]";
    }

    private void enforceAnalyzerMode(String source) {
        boolean requested = ANALYZER_MODE != null && ANALYZER_MODE;
        if (!requested && !analyzerModeLogged) {
            Log.warn(logPrefix("ANALYZER")
                    + " Analyzer mode forced on; trading disabled by design. source=" + source);
            analyzerModeLogged = true;
        }
        ANALYZER_MODE = true;
        SMOKE_TEST_MODE = true;
        INFO = "ANALYZER / NO ORDERS. " + defaultInfo();
        if ("initialize".equals(source)) {
            ENABLED = false;
        }
    }
}
