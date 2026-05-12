package br.unifei.sd;

public class Opportunity {
    private String symbol;
    private String patternType;
    private String perfilAlvo;
    private long detectedAt;
    private double triggerPrice;
    private double triggerVolume;
    private String description;

    public Opportunity() {
    }

    public Opportunity(
            String symbol,
            String patternType,
            String perfilAlvo,
            long detectedAt,
            double triggerPrice,
            double triggerVolume,
            String description) {
        this.symbol = symbol;
        this.patternType = patternType;
        this.perfilAlvo = perfilAlvo;
        this.detectedAt = detectedAt;
        this.triggerPrice = triggerPrice;
        this.triggerVolume = triggerVolume;
        this.description = description;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getPatternType() {
        return patternType;
    }

    public void setPatternType(String patternType) {
        this.patternType = patternType;
    }

    public String getPerfilAlvo() {
        return perfilAlvo;
    }

    public void setPerfilAlvo(String perfilAlvo) {
        this.perfilAlvo = perfilAlvo;
    }

    public long getDetectedAt() {
        return detectedAt;
    }

    public void setDetectedAt(long detectedAt) {
        this.detectedAt = detectedAt;
    }

    public double getTriggerPrice() {
        return triggerPrice;
    }

    public void setTriggerPrice(double triggerPrice) {
        this.triggerPrice = triggerPrice;
    }

    public double getTriggerVolume() {
        return triggerVolume;
    }

    public void setTriggerVolume(double triggerVolume) {
        this.triggerVolume = triggerVolume;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    @Override
    public String toString() {
        return "Opportunity{"
                + "symbol='" + symbol + '\''
                + ", patternType='" + patternType + '\''
                + ", perfilAlvo='" + perfilAlvo + '\''
                + ", detectedAt=" + detectedAt
                + ", triggerPrice=" + triggerPrice
                + ", triggerVolume=" + triggerVolume
                + ", description='" + description + '\''
                + '}';
    }
}
