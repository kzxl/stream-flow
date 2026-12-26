using System;
using System.Collections.Generic;
using System.ComponentModel;

namespace StreamFlow.Demo.WinForms;

/// <summary>
/// One order row bound to the grid. Raises <see cref="PropertyChanged"/> only when a value actually changes.
/// </summary>
public sealed class OrderRecord : INotifyPropertyChanged
{
    private string _code = string.Empty;
    private string _customer = string.Empty;
    private string _warehouse = string.Empty;
    private string _status = string.Empty;
    private int _quantity;
    private decimal _amount;
    private long _version;
    private DateTime _updatedTime;

    public event PropertyChangedEventHandler? PropertyChanged;

    public string Code
    {
        get => _code;
        set => Set(ref _code, value ?? string.Empty, nameof(Code));
    }

    public string Customer
    {
        get => _customer;
        set => Set(ref _customer, value ?? string.Empty, nameof(Customer));
    }

    public string Warehouse
    {
        get => _warehouse;
        set => Set(ref _warehouse, value ?? string.Empty, nameof(Warehouse));
    }

    public string Status
    {
        get => _status;
        set => Set(ref _status, value ?? string.Empty, nameof(Status));
    }

    public int Quantity
    {
        get => _quantity;
        set => Set(ref _quantity, value, nameof(Quantity));
    }

    public decimal Amount
    {
        get => _amount;
        set => Set(ref _amount, value, nameof(Amount));
    }

    public long Version
    {
        get => _version;
        set => Set(ref _version, value, nameof(Version));
    }

    /// <summary>Last update time, converted to local time for display.</summary>
    public DateTime UpdatedTime
    {
        get => _updatedTime;
        set => Set(ref _updatedTime, value, nameof(UpdatedTime));
    }

    private void Set<T>(ref T field, T value, string propertyName)
    {
        if (EqualityComparer<T>.Default.Equals(field, value))
        {
            return;
        }

        field = value;
        PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(propertyName));
    }
}
