package br.unifei.sd;

import com.fasterxml.jackson.annotation.JsonProperty;

public class TradeEvent {
    private String symbol;
    private double price;
    private double volume;
    private long timestamp;
    private String setor;

    @JsonProperty("perfil_alvo")
    private String perfilAlvo;

    public TradeEvent() {
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public double getPrice() {
        return price;
    }

    public void setPrice(double price) {
        this.price = price;
    }

    public double getVolume() {
        return volume;
    }

    public void setVolume(double volume) {
        this.volume = volume;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String getSetor() {
        return setor;
    }

    public void setSetor(String setor) {
        this.setor = setor;
    }

    @JsonProperty("perfil_alvo")
    public String getPerfilAlvo() {
        return perfilAlvo;
    }

    @JsonProperty("perfil_alvo")
    public void setPerfilAlvo(String perfilAlvo) {
        this.perfilAlvo = perfilAlvo;
    }

    @Override
    public String toString() {
        return "TradeEvent{"
                + "symbol='" + symbol + '\''
                + ", price=" + price
                + ", volume=" + volume
                + ", timestamp=" + timestamp
                + ", setor='" + setor + '\''
                + ", perfilAlvo='" + perfilAlvo + '\''
                + '}';
    }
}
